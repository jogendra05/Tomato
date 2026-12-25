import type { Kafka } from 'kafkajs';
import type { PrismaClient } from '@prisma/client';
import { parseEventEnvelope } from '../../shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../../shared/kafka/topics.js';
import { getLogger } from '../../shared/observability/logger.js';
import { publishKafkaMessages, type KafkaMessage } from '../kafka/producer.js';
import { isRecordRefused } from '../kafka/publish-error.js';
import { nextOutboxDelayMs, truncateOutboxError } from './backoff.js';
import {
  claimDueOutbox,
  markOutboxBatchPublished,
  markOutboxDeadLettered,
  markOutboxRetry,
  releaseOutboxBatch,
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
  /** Handed back uncounted because Kafka was unavailable. */
  released: number;
  /** Milliseconds until another row can be claimed; null when no unpublished row is left. */
  nextDueInMs: number | null;
};

type RelayOptions = {
  prisma: PrismaClient;
  kafka: Kafka;
  workerId: string;
  batchSize: number;
  leaseSeconds: number;
  maxAttempts: number;
  hooks?: RelayHooks;
};

type PublishableEvent = { event: ClaimedOutboxEvent; message: KafkaMessage };

function toMessage(event: ClaimedOutboxEvent): KafkaMessage {
  const envelope = parseEventEnvelope(event.payload);
  if (envelope.event_id !== event.id) {
    throw new Error('Outbox payload event_id does not match the outbox row id');
  }
  if (envelope.aggregate_id !== event.aggregateId) {
    throw new Error('Outbox payload aggregate_id does not match the outbox row');
  }
  return { key: event.aggregateId, value: JSON.stringify(envelope) };
}

/** The event itself is at fault, so its attempts are limited. */
async function handleBadEvent(
  options: RelayOptions,
  event: ClaimedOutboxEvent,
  error: unknown,
  result: RelayBatchResult,
): Promise<void> {
  const lastError = truncateOutboxError(error);
  const context = {
    err: error,
    event_id: event.id,
    event_type: event.eventType,
    aggregate_id: event.aggregateId,
    attempt_count: event.attemptCount,
  };

  if (event.attemptCount < options.maxAttempts) {
    getLogger().error(context, 'Outbox event cannot be published; will retry');
    const retried = await markOutboxRetry(options.prisma, {
      eventId: event.id,
      workerId: options.workerId,
      lastError,
      delayMs: nextOutboxDelayMs(event.attemptCount),
    });
    result.retried += retried ? 1 : 0;
    return;
  }

  try {
    await publishKafkaMessages({
      kafka: options.kafka,
      topic: DOMAIN_EVENTS_DLQ_TOPIC,
      messages: [{ key: event.aggregateId, value: JSON.stringify(event.payload) }],
    });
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
    getLogger().error(context, 'Outbox event dead-lettered; fix it, then run outbox:redrive');
    result.deadLettered += 1;
  }
}

async function markPublished(
  options: RelayOptions,
  sent: PublishableEvent[],
  result: RelayBatchResult,
): Promise<void> {
  for (const { event } of sent) {
    await options.hooks?.afterPublishBeforeMark?.(event);
  }
  result.published += await markOutboxBatchPublished(options.prisma, {
    eventIds: sent.map(({ event }) => event.id),
    workerId: options.workerId,
  });
}

async function release(
  options: RelayOptions,
  unsent: PublishableEvent[],
  error: unknown,
  result: RelayBatchResult,
): Promise<void> {
  getLogger().warn(
    { err: error, events: unsent.length, oldest_event_id: unsent[0]?.event.id },
    'Kafka unavailable; outbox events kept for later',
  );
  result.released += await releaseOutboxBatch(options.prisma, {
    eventIds: unsent.map(({ event }) => event.id),
    workerId: options.workerId,
    lastError: truncateOutboxError(error),
  });
}

export async function relayOutboxBatch(options: RelayOptions): Promise<RelayBatchResult> {
  const claim = await claimDueOutbox(options.prisma, options);
  const result: RelayBatchResult = {
    claimed: claim.events.length,
    published: 0,
    retried: 0,
    deadLettered: 0,
    released: 0,
    nextDueInMs: claim.nextDueInMs,
  };

  const publishable: PublishableEvent[] = [];
  for (const event of claim.events) {
    try {
      publishable.push({ event, message: toMessage(event) });
    } catch (error: unknown) {
      await handleBadEvent(options, event, error, result);
    }
  }
  if (publishable.length === 0) {
    return result;
  }

  try {
    await publishKafkaMessages({
      kafka: options.kafka,
      topic: DOMAIN_EVENTS_TOPIC,
      messages: publishable.map(({ message }) => message),
    });
  } catch (error: unknown) {
    if (!isRecordRefused(error)) {
      await release(options, publishable, error, result);
      return result;
    }
    await publishOneByOne(options, publishable, result);
    return result;
  }

  await markPublished(options, publishable, result);
  return result;
}

/** Kafka refused a batch because of one record. Finds that record without holding up the rest. */
async function publishOneByOne(
  options: RelayOptions,
  publishable: PublishableEvent[],
  result: RelayBatchResult,
): Promise<void> {
  for (const [index, item] of publishable.entries()) {
    try {
      await publishKafkaMessages({
        kafka: options.kafka,
        topic: DOMAIN_EVENTS_TOPIC,
        messages: [item.message],
      });
    } catch (error: unknown) {
      if (!isRecordRefused(error)) {
        await release(options, publishable.slice(index), error, result);
        return;
      }
      await handleBadEvent(options, item.event, error, result);
      continue;
    }
    await markPublished(options, [item], result);
  }
}
