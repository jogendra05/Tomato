import { loadEnv, EnvValidationError } from './config/env.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { connectRedis, disconnectRedis, getRedisClient } from './infrastructure/redis/client.js';
import { disconnectPrisma, getPrismaClient } from './shared/database/prisma.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';
import { startDispatchConsumer } from './workers/dispatch.worker.js';
import { startOfferExpiryLoop } from './workers/offer-expiry.worker.js';
import { startOutboxRelay, type OutboxRelayHandle } from './workers/outbox-relay.worker.js';

async function main(): Promise<void> {
  const env = loadEnv();
  const logger = createLogger({ level: env.LOG_LEVEL, name: 'tomato-worker' });
  setLogger(logger);

  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: env.WORKER_DB_CONNECTION_LIMIT,
    role: 'worker',
  });
  const redis = getRedisClient(env.REDIS_URL);
  const kafka = getKafkaAdapter({
    brokers: env.KAFKA_BROKERS,
    clientId: `${env.KAFKA_CLIENT_ID}-worker`,
    logLevel: env.LOG_LEVEL,
  });

  const handles: {
    relay?: OutboxRelayHandle;
    expiry?: { stop: () => Promise<void> };
    dispatchStop?: () => Promise<void>;
  } = {};

  registerShutdownHooks({
    processName: 'worker',
    hooks: [
      async () => {
        if (handles.relay) {
          await handles.relay.stop();
        }
        if (handles.expiry) {
          await handles.expiry.stop();
        }
        if (handles.dispatchStop) {
          await handles.dispatchStop();
        }
      },
      disconnectKafka,
      disconnectRedis,
      disconnectPrisma,
    ],
  });

  logger.info('Worker process started and waiting');

  try {
    await connectRedis(redis);
  } catch (error: unknown) {
    logger.error({ err: error }, 'Worker Redis connect failed; dispatch will retry');
  }

  while (!handles.dispatchStop) {
    try {
      const dispatch = await startDispatchConsumer({
        prisma,
        redis,
        kafka: kafka.kafka,
        env,
      });
      handles.dispatchStop = dispatch.stop;
    } catch (error: unknown) {
      logger.error({ err: error }, 'Dispatch consumer failed to start; retrying');
      await new Promise((resolve) => {
        setTimeout(resolve, 1000);
      });
    }
  }

  handles.relay = startOutboxRelay({
    prisma,
    kafka: kafka.kafka,
    env,
    workerId: `worker-${process.pid}`,
  });
  handles.expiry = startOfferExpiryLoop({ prisma, redis, env });
  logger.info('Outbox relay and dispatch are active');
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error('Worker process failed to start');
  process.exit(1);
});
