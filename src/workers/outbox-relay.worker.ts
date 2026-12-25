import type { Kafka } from 'kafkajs';
import type { PrismaClient } from '@prisma/client';
import type { Env } from '../config/env.js';
import { ensureDomainTopics } from '../infrastructure/kafka/topics.js';
import { relayOutboxBatch } from '../infrastructure/outbox/relay.js';
import { getLogger } from '../shared/observability/logger.js';

const FAILURE_DELAY_BASE_MS = 1000;
const FAILURE_DELAY_MAX_MS = 15_000;

export type OutboxRelayHandle = {
  /** New rows may be due. Safe to call at any rate. */
  wake: () => void;
  stop: () => Promise<void>;
};

/**
 * Publishes due outbox rows. It runs when woken, when the next delayed row is due, and at least
 * every WORKER_IDLE_POLL_SECONDS. OUTBOX_POLL_MS is the shortest time between two runs that did
 * not fill a batch, so a burst of wake-ups costs one query.
 */
export function startOutboxRelay(options: {
  prisma: PrismaClient;
  kafka: Kafka;
  env: Env;
  workerId: string;
}): OutboxRelayHandle {
  const { env } = options;
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> | undefined;
  let woken = false;
  let kafkaReady = false;
  let failures = 0;
  let failingSince = 0;

  /** Returns the delay before the next run. */
  const tick = async (): Promise<number> => {
    try {
      if (!kafkaReady) {
        // Also the recovery check: while Kafka is down this fails before touching PostgreSQL.
        await ensureDomainTopics({
          kafka: options.kafka,
          partitions: env.KAFKA_NUM_PARTITIONS,
          retentionMs: env.KAFKA_RETENTION_MS,
          retentionBytes: env.KAFKA_RETENTION_BYTES,
        });
        kafkaReady = true;
      }

      const result = await relayOutboxBatch({
        prisma: options.prisma,
        kafka: options.kafka,
        workerId: options.workerId,
        batchSize: env.OUTBOX_BATCH_SIZE,
        leaseSeconds: env.OUTBOX_LEASE_SECONDS,
        maxAttempts: env.OUTBOX_MAX_ATTEMPTS,
      });
      if (result.released > 0) {
        throw new Error('Kafka did not accept the outbox batch');
      }
      if (failures > 0) {
        getLogger().info(
          { failures, outage_ms: Date.now() - failingSince },
          'Outbox relay recovered',
        );
        failures = 0;
      }
      if (result.claimed >= env.OUTBOX_BATCH_SIZE) {
        return 0;
      }
      const idleMs = env.WORKER_IDLE_POLL_SECONDS * 1000;
      return Math.max(env.OUTBOX_POLL_MS, Math.min(result.nextDueInMs ?? idleMs, idleMs));
    } catch (error: unknown) {
      kafkaReady = false;
      failures += 1;
      if (failures === 1) {
        failingSince = Date.now();
      }
      const delayMs = Math.min(FAILURE_DELAY_MAX_MS, FAILURE_DELAY_BASE_MS * 2 ** (failures - 1));
      getLogger().error(
        { err: error, failures, outage_ms: Date.now() - failingSince, retry_in_ms: delayMs },
        'Outbox relay stopped publishing; events stay queued',
      );
      return delayMs;
    }
  };

  const run = (): void => {
    timer = undefined;
    woken = false;
    inFlight = tick().then((delayMs) => {
      inFlight = undefined;
      if (!stopped) {
        // A failed run keeps its backoff even when woken, so an outage is not a tight loop.
        const soon = woken && failures === 0;
        timer = setTimeout(run, soon ? Math.min(delayMs, env.OUTBOX_POLL_MS) : delayMs);
      }
    });
  };

  run();

  return {
    wake: () => {
      if (stopped || woken) {
        return;
      }
      woken = true;
      if (inFlight || failures > 0) {
        return;
      }
      clearTimeout(timer);
      timer = setTimeout(run, env.OUTBOX_POLL_MS);
    },
    stop: async () => {
      stopped = true;
      clearTimeout(timer);
      await inFlight;
    },
  };
}
