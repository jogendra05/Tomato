import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Kafka } from 'kafkajs';
import type { Env } from '../config/env.js';
import { startKafkaConsumer } from '../infrastructure/kafka/consumer.js';
import { recordConsumerEvent } from '../infrastructure/outbox/inbox.js';
import { handleDispatchRequested } from '../modules/dispatch/dispatch.service.js';
import { parseEventEnvelope } from '../shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_TOPIC } from '../shared/kafka/topics.js';
import { getLogger } from '../shared/observability/logger.js';

export const DISPATCH_CONSUMER_NAME = 'tomato-dispatch';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function readDispatchOrderId(payloadOrderId: unknown, aggregateId: string): string | null {
  if (typeof payloadOrderId === 'string' && UUID_PATTERN.test(payloadOrderId)) {
    return payloadOrderId;
  }
  if (UUID_PATTERN.test(aggregateId)) {
    return aggregateId;
  }
  return null;
}

export async function startDispatchConsumer(options: {
  prisma: PrismaClient;
  redis: Redis;
  kafka: Kafka;
  env: Env;
}): Promise<{ stop: () => Promise<void> }> {
  return await startKafkaConsumer({
    kafka: options.kafka,
    groupId: DISPATCH_CONSUMER_NAME,
    topic: DOMAIN_EVENTS_TOPIC,
    onMessage: async (value) => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(value) as unknown;
      } catch (error: unknown) {
        getLogger().error({ err: error }, 'Dispatch consumer received invalid JSON');
        return;
      }

      let envelope;
      try {
        envelope = parseEventEnvelope(parsed);
      } catch (error: unknown) {
        getLogger().error({ err: error }, 'Dispatch consumer received an invalid event envelope');
        return;
      }
      if (envelope.event_type !== 'dispatch.requested') {
        return;
      }

      const orderId = readDispatchOrderId(envelope.payload.order_id, envelope.aggregate_id);
      if (!orderId) {
        getLogger().error(
          { event_id: envelope.event_id },
          'Dispatch consumer received a dispatch.requested event without a valid order id',
        );
        return;
      }

      const existing = await options.prisma.consumerInbox.findUnique({
        where: {
          consumerName_eventId: {
            consumerName: DISPATCH_CONSUMER_NAME,
            eventId: envelope.event_id,
          },
        },
      });
      if (existing) {
        return;
      }

      await handleDispatchRequested({
        prisma: options.prisma,
        redis: options.redis,
        env: options.env,
        orderId,
      });
      await recordConsumerEvent(options.prisma, DISPATCH_CONSUMER_NAME, envelope.event_id);
    },
  });
}
