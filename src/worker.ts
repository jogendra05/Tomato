import { loadEnv, EnvValidationError } from './config/env.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { disconnectRedis, getRedisClient } from './infrastructure/redis/client.js';
import { disconnectPrisma, getPrismaClient } from './shared/database/prisma.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';

const WORKER_KEEP_ALIVE_INTERVAL_MS = 60_000;

async function main(): Promise<void> {
  const env = loadEnv();
  const logger = createLogger({ level: env.LOG_LEVEL, name: 'tomato-worker' });
  setLogger(logger);

  getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: env.WORKER_DB_CONNECTION_LIMIT,
    role: 'worker',
  });
  getRedisClient(env.REDIS_URL);
  getKafkaAdapter({
    brokers: env.KAFKA_BROKERS,
    clientId: `${env.KAFKA_CLIENT_ID}-worker`,
    logLevel: env.LOG_LEVEL,
  });

  logger.info('Worker process started and waiting; outbox and dispatch loops are not active in M1');

  // A referenced timer is required: an unresolved Promise and signal listeners
  // do not keep the Node.js event loop alive when M1 has no consumers.
  const keepAliveTimer = setInterval(() => {
    // Idle M1 keep-alive. Outbox relay and dispatch loops start in later modules.
  }, WORKER_KEEP_ALIVE_INTERVAL_MS);

  registerShutdownHooks({
    processName: 'worker',
    hooks: [
      async () => {
        clearInterval(keepAliveTimer);
      },
      disconnectKafka,
      disconnectRedis,
      disconnectPrisma,
    ],
  });
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error('Worker process failed to start');
  process.exit(1);
});
