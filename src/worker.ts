import { loadEnv, EnvValidationError } from './config/env.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { disconnectRedis, getRedisClient } from './infrastructure/redis/client.js';
import { disconnectPrisma, getPrismaClient } from './shared/database/prisma.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';
import { startOutboxRelay } from './workers/outbox-relay.worker.js';

async function main(): Promise<void> {
  const env = loadEnv();
  const logger = createLogger({ level: env.LOG_LEVEL, name: 'tomato-worker' });
  setLogger(logger);

  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: env.WORKER_DB_CONNECTION_LIMIT,
    role: 'worker',
  });
  getRedisClient(env.REDIS_URL);
  const kafka = getKafkaAdapter({
    brokers: env.KAFKA_BROKERS,
    clientId: `${env.KAFKA_CLIENT_ID}-worker`,
    logLevel: env.LOG_LEVEL,
  });

  const relay = startOutboxRelay({
    prisma,
    kafka: kafka.kafka,
    env,
    workerId: `worker-${process.pid}`,
  });

  registerShutdownHooks({
    processName: 'worker',
    hooks: [
      async () => {
        await relay.stop();
      },
      disconnectKafka,
      disconnectRedis,
      disconnectPrisma,
    ],
  });

  logger.info('Worker process started and waiting; outbox relay is active');
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error('Worker process failed to start');
  process.exit(1);
});
