import { createServer } from 'node:http';
import { createApp } from './app.js';
import { loadEnv } from './config/env.js';
import { HEALTH_CHECK_TIMEOUT_MS } from './config/constants.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { disconnectRedis, getRedisClient, pingRedis } from './infrastructure/redis/client.js';
import { createApiHeartbeat } from './infrastructure/redis/api-heartbeat.js';
import { createTrackingHub } from './modules/tracking/hub.js';
import { disconnectPrisma, getPrismaClient, pingPrisma } from './shared/database/prisma.js';
import { EnvValidationError } from './config/env.js';
import { answerUnreadableRequests } from './shared/http/client-error.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { describeStartError } from './shared/process/start-error.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';

async function main(): Promise<void> {
  const env = loadEnv();
  const logger = createLogger({ level: env.LOG_LEVEL, name: 'tomato-api' });
  setLogger(logger);

  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: env.API_DB_CONNECTION_LIMIT,
    role: 'api',
  });
  const redis = getRedisClient(env.REDIS_URL);
  const kafka = getKafkaAdapter({
    brokers: env.KAFKA_BROKERS,
    clientId: env.KAFKA_CLIENT_ID,
    logLevel: env.LOG_LEVEL,
  });
  const trackingHub = createTrackingHub({ prisma, redis, env });

  const app = createApp({
    env,
    prisma,
    redis,
    trackingHub,
    checkers: {
      postgres: async () => {
        await pingPrisma(prisma, HEALTH_CHECK_TIMEOUT_MS);
      },
      redis: async () => {
        await pingRedis(redis, HEALTH_CHECK_TIMEOUT_MS);
      },
      kafka: async () => {
        await kafka.ping(HEALTH_CHECK_TIMEOUT_MS);
      },
    },
  });

  const server = createServer(app);
  answerUnreadableRequests(server);
  const apiHeartbeat = createApiHeartbeat(redis);
  registerShutdownHooks({
    processName: 'api',
    server,
    // Open streams never finish by themselves, so the server could not close.
    beforeServerClose: async () => {
      await apiHeartbeat.stop();
      await trackingHub.close();
    },
    hooks: [disconnectKafka, disconnectRedis, disconnectPrisma],
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(env.PORT, () => {
      server.off('error', reject);
      logger.info({ port: env.PORT }, 'API process listening');
      resolve();
    });
  });
  // Only once requests are accepted: from here on, a rider who stays silent really is silent.
  apiHeartbeat.start();
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error(`API process failed to start: ${describeStartError(error)}`);
  process.exit(1);
});
