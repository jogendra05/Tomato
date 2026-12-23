import type { Kafka } from 'kafkajs';
import type { PrismaClient } from '@prisma/client';
import type { Env } from '../config/env.js';
import { ensureDomainTopics } from '../infrastructure/kafka/topics.js';
import { relayOutboxBatch } from '../infrastructure/outbox/relay.js';
import { getLogger } from '../shared/observability/logger.js';

export type OutboxRelayHandle = {
  stop: () => Promise<void>;
};

export function startOutboxRelay(options: {
  prisma: PrismaClient;
  kafka: Kafka;
  env: Env;
  workerId: string;
}): OutboxRelayHandle {
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> = Promise.resolve();
  let topicsReady = false;

  const tick = async (): Promise<void> => {
    if (stopped) {
      return;
    }

    try {
      if (!topicsReady) {
        await ensureDomainTopics({
          kafka: options.kafka,
          partitions: options.env.KAFKA_NUM_PARTITIONS,
          retentionMs: options.env.KAFKA_RETENTION_MS,
          retentionBytes: options.env.KAFKA_RETENTION_BYTES,
        });
        topicsReady = true;
      }

      await relayOutboxBatch({
        prisma: options.prisma,
        kafka: options.kafka,
        workerId: options.workerId,
        batchSize: options.env.OUTBOX_BATCH_SIZE,
        leaseSeconds: options.env.OUTBOX_LEASE_SECONDS,
        maxAttempts: options.env.OUTBOX_MAX_ATTEMPTS,
      });
    } catch (error: unknown) {
      topicsReady = false;
      getLogger().error({ err: error }, 'Outbox relay tick failed');
    }
  };

  const schedule = (): void => {
    if (stopped) {
      return;
    }
    timer = setTimeout(() => {
      inFlight = tick().finally(() => {
        schedule();
      });
    }, options.env.OUTBOX_POLL_MS);
  };

  inFlight = tick().finally(() => {
    schedule();
  });

  return {
    stop: async () => {
      stopped = true;
      if (timer) {
        clearTimeout(timer);
      }
      await inFlight;
    },
  };
}
