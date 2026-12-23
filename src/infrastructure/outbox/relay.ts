import type { Kafka } from 'kafkajs';
import type { PrismaClient } from '@prisma/client';
import { parseEventEnvelope } from '../../shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../../shared/kafka/topics.js';
import { getLogger } from '../../shared/observability/logger.js';
import { publishKafkaMessage } from '../kafka/producer.js';
import { nextOutboxDelayMs, truncateOutboxError } from './backoff.js';
import {
  claimOutboxBatch,
  markOutboxDeadLettered,
  markOutboxPublished,
  markOutboxRetry,
  type ClaimedOutboxEvent,
} from './claim.js';

export type RelayHooks = {
  afterPublishBeforeMark?: (event: ClaimedOutboxEvent) => Promise<void>;
};

export type RelayBatchResult = {
  claimed: number;
  published: number;
  retried: number;
  deadLettered: number;
};

function envelopeJson(event: ClaimedOutboxEvent): string {
  const envelope = parseEventEnvelope(event.payload);
  if (envelope.event_id !== event.id) {
    throw new Error('Outbox payload event_id does not match the outbox row id');
  }
  if (envelope.aggregate_id !== event.aggregateId) {
    throw new Error('Outbox payload aggregate_id does not match the outbox row');
  }
  return JSON.stringify(envelope);
}

async function publishClaimedEvent(
  kafka: Kafka,
  event: ClaimedOutboxEvent,
  topic: string,
): Promise<void> {
  await publishKafkaMessage({
    kafka,
    topic,
    key: event.aggregateId,
    value: envelopeJson(event),
  });
}

export async function relayOutboxBatch(options: {
  prisma: PrismaClient;
  kafka: Kafka;
  workerId: string;
  batchSize: number;
  leaseSeconds: number;
  maxAttempts: number;
  hooks?: RelayHooks;
}): Promise<RelayBatchResult> {
  const claimed = await claimOutboxBatch(options.prisma, {
    workerId: options.workerId,
    batchSize: options.batchSize,
    leaseSeconds: options.leaseSeconds,
  });

  const result: RelayBatchResult = {
    claimed: claimed.length,
    published: 0,
    retried: 0,
    deadLettered: 0,
  };

  for (const event of claimed) {
    try {
      await publishClaimedEvent(options.kafka, event, DOMAIN_EVENTS_TOPIC);
    } catch (error: unknown) {
      const lastError = truncateOutboxError(error);
      getLogger().error(
        { err: error, event_id: event.id, attempt_count: event.attemptCount },
        'Outbox publish failed',
      );

      if (event.attemptCount >= options.maxAttempts) {
        try {
          await publishClaimedEvent(options.kafka, event, DOMAIN_EVENTS_DLQ_TOPIC);
        } catch (dlqError: unknown) {
          getLogger().error(
            { err: dlqError, event_id: event.id },
            'Outbox dead-letter publish failed; row retained for operator redrive',
          );
        }
        const deadLettered = await markOutboxDeadLettered(options.prisma, {
          eventId: event.id,
          workerId: options.workerId,
          lastError,
        });
        if (deadLettered) {
          result.deadLettered += 1;
        }
        continue;
      }

      const retried = await markOutboxRetry(options.prisma, {
        eventId: event.id,
        workerId: options.workerId,
        lastError,
        delayMs: nextOutboxDelayMs(event.attemptCount),
      });
      if (retried) {
        result.retried += 1;
      }
      continue;
    }

    if (options.hooks?.afterPublishBeforeMark) {
      await options.hooks.afterPublishBeforeMark(event);
    }
    const published = await markOutboxPublished(options.prisma, {
      eventId: event.id,
      workerId: options.workerId,
    });
    if (published) {
      result.published += 1;
    }
  }

  return result;
}
