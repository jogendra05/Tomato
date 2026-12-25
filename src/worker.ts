import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { loadEnv, EnvValidationError } from './config/env.js';
import { disconnectKafka, getKafkaAdapter } from './infrastructure/kafka/client.js';
import { ensureDomainTopics } from './infrastructure/kafka/topics.js';
import { subscribeWorkerWake } from './infrastructure/outbox/wake.js';
import { connectRedis, disconnectRedis, getRedisClient } from './infrastructure/redis/client.js';
import { disconnectPrisma, getPrismaClient } from './shared/database/prisma.js';
import { createLogger, setLogger } from './shared/observability/logger.js';
import { describeStartError } from './shared/process/start-error.js';
import { registerShutdownHooks } from './shared/process/shutdown.js';
import { startWorkerHealthFile } from './shared/process/worker-health.js';
import { startDispatchConsumer } from './workers/dispatch.worker.js';
import { startMaintenance } from './workers/maintenance.worker.js';
import { startOfferExpiryLoop, type OfferExpiryHandle } from './workers/offer-expiry.worker.js';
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
    expiry?: OfferExpiryHandle;
    dispatch?: { stop: () => Promise<void> };
    tracking?: { stop: () => Promise<void> };
    maintenance?: { stop: () => Promise<void> };
    wake?: { stop: () => Promise<void> };
    health?: { stop: () => void };
  } = {};
  let stopping = false;

  registerShutdownHooks({
    processName: 'worker',
    hooks: [
      async () => {
        stopping = true;
        handles.health?.stop();
        await handles.wake?.stop();
        await handles.relay?.stop();
        await Promise.all([
          handles.expiry?.stop(),
          handles.maintenance?.stop(),
          handles.dispatch?.stop(),
          handles.tracking?.stop(),
        ]);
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

  // These need only PostgreSQL and Redis, so they must not wait for Kafka.
  handles.expiry = startOfferExpiryLoop({
    prisma,
    redis,
    env,
    onCleared: () => handles.relay?.wake(),
  });
  handles.maintenance = startMaintenance({ prisma, redis, env });
  handles.wake = subscribeWorkerWake(redis, () => handles.relay?.wake());

  /** Tries until it works. Returns undefined only when the process is stopping. */
  const untilStarted = async <T>(what: string, start: () => Promise<T>): Promise<T | undefined> => {
    while (!stopping) {
      try {
        return await start();
      } catch (error: unknown) {
        logger.error({ err: error }, `${what} failed; retrying`);
        await new Promise((resolve) => {
          setTimeout(resolve, 1000);
        });
      }
    }
    return undefined;
  };

  // Consumers cannot subscribe to a topic that does not exist, and the broker does not
  // auto-create topics, so a new broker must be bootstrapped before any consumer starts.
  await untilStarted('Kafka topic bootstrap', () =>
    ensureDomainTopics({
      kafka: kafka.kafka,
      partitions: env.KAFKA_NUM_PARTITIONS,
      retentionMs: env.KAFKA_RETENTION_MS,
      retentionBytes: env.KAFKA_RETENTION_BYTES,
    }),
  );
  const startDispatch = untilStarted('Dispatch consumer', () =>
    startDispatchConsumer({
      prisma,
      redis,
      kafka: kafka.kafka,
      env,
      onDispatched: () => {
        handles.relay?.wake();
        handles.expiry?.wake();
      },
    }),
  );
  const startTracking = untilStarted('Tracking consumer', () =>
    startTrackingRelay({
      prisma,
      redis,
      kafka: kafka.kafka,
      concurrency: env.TRACKING_CONCURRENCY,
    }),
  );
  // Each is registered as soon as it runs, so shutdown can stop it while the other still joins.
  await Promise.all([
    startDispatch.then((handle) => {
      handles.dispatch = handle;
    }),
    startTracking.then((handle) => {
      handles.tracking = handle;
    }),
  ]);
  if (stopping) {
    return;
  }

  handles.relay = startOutboxRelay({
    prisma,
    kafka: kafka.kafka,
    env,
    // A PID alone repeats: every container's first process has the same one.
    workerId: `worker-${hostname()}-${process.pid}-${randomUUID()}`,
  });
  handles.health = startWorkerHealthFile();
  logger.info('Outbox relay, dispatch, and tracking are active');
}

main().catch((error: unknown) => {
  if (error instanceof EnvValidationError) {
    console.error(error.message);
    process.exit(1);
  }
  console.error(`Worker process failed to start: ${describeStartError(error)}`);
  process.exit(1);
});
