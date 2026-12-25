import { loadEnv, EnvValidationError } from './config/env.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { ensureDomainTopics } from './infrastructure/kafka/topics.js';
import { connectRedis, disconnectRedis, getRedisClient } from './infrastructure/redis/client.js';
import { disconnectPrisma, getPrismaClient } from './shared/database/prisma.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';
import { startDispatchConsumer } from './workers/dispatch.worker.js';
import { startOfferExpiryLoop } from './workers/offer-expiry.worker.js';
import { startOutboxRelay, type OutboxRelayHandle } from './workers/outbox-relay.worker.js';
import { startTrackingRelay } from './workers/tracking-relay.worker.js';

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
    trackingStop?: () => Promise<void>;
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
        if (handles.trackingStop) {
          await handles.trackingStop();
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

  // Consumers cannot subscribe to a topic that does not exist, and the broker does not
  // auto-create topics, so a new broker must be bootstrapped before any consumer starts.
  let topicsReady = false;
  while (!topicsReady) {
    try {
      await ensureDomainTopics({
        kafka: kafka.kafka,
        partitions: env.KAFKA_NUM_PARTITIONS,
        retentionMs: env.KAFKA_RETENTION_MS,
        retentionBytes: env.KAFKA_RETENTION_BYTES,
      });
      topicsReady = true;
    } catch (error: unknown) {
      logger.error({ err: error }, 'Kafka topic bootstrap failed; retrying');
      await new Promise((resolve) => {
        setTimeout(resolve, 1000);
      });
    }
  }

  while (!handles.dispatchStop || !handles.trackingStop) {
    if (!handles.dispatchStop) {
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
      }
    }
    if (!handles.trackingStop) {
      try {
        const tracking = await startTrackingRelay({
          prisma,
          redis,
          kafka: kafka.kafka,
        });
        handles.trackingStop = tracking.stop;
      } catch (error: unknown) {
        logger.error({ err: error }, 'Tracking consumer failed to start; retrying');
      }
    }
    if (!handles.dispatchStop || !handles.trackingStop) {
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
  logger.info('Outbox relay, dispatch, and tracking are active');
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error('Worker process failed to start');
  process.exit(1);
});
