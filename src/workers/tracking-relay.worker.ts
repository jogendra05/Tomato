import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Kafka } from 'kafkajs';
import { startKafkaConsumer } from '../infrastructure/kafka/consumer.js';
import { recordConsumerEvent } from '../infrastructure/outbox/inbox.js';
import { TRACKING_EVENTS_CHANNEL } from '../infrastructure/redis/location-keys.js';
import { connectRedis } from '../infrastructure/redis/client.js';
import { parseEventEnvelope } from '../shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_TOPIC } from '../shared/kafka/topics.js';
import { getLogger } from '../shared/observability/logger.js';

export const TRACKING_CONSUMER_NAME = 'tomato-tracking';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

const TRACKED_EVENT_TYPES = new Set([
  'order.created',
  'payment.succeeded',
  'order.accepted',
  'order.ready',
  'dispatch.requested',
  'dispatch.offer_created',
  'dispatch.offer_accepted',
  'dispatch.offer_expired',
  'dispatch.offer_rejected',
  'order.picked_up',
  'order.delivered',
  'order.cancelled',
]);

function readOrderId(payloadOrderId: unknown, aggregateId: string): string | null {
  if (typeof payloadOrderId === 'string' && UUID_PATTERN.test(payloadOrderId)) {
    return payloadOrderId;
  }
  if (UUID_PATTERN.test(aggregateId)) {
    return aggregateId;
  }
  return null;
}

export async function publishTrackingStatus(options: {
  prisma: PrismaClient;
  redis: Redis;
  orderId: string;
}): Promise<void> {
  const order = await options.prisma.order.findUnique({
    where: { id: options.orderId },
    select: {
      id: true,
      status: true,
      dispatchStatus: true,
      assignedRiderId: true,
    },
  });
  if (!order) {
    return;
  }

  const lastEvent = await options.prisma.orderEvent.findFirst({
    where: { orderId: order.id },
    orderBy: { sequence: 'desc' },
    select: { sequence: true },
  });

  await connectRedis(options.redis);
  await options.redis.publish(
    TRACKING_EVENTS_CHANNEL,
    JSON.stringify({
      type: 'status',
      order_id: order.id,
      status: order.status,
      dispatch_status: order.dispatchStatus,
      assigned_rider_id: order.assignedRiderId,
      sequence: lastEvent?.sequence ?? null,
    }),
  );
}

export async function startTrackingRelay(options: {
  prisma: PrismaClient;
  redis: Redis;
  kafka: Kafka;
}): Promise<{ stop: () => Promise<void> }> {
  return await startKafkaConsumer({
    kafka: options.kafka,
    groupId: TRACKING_CONSUMER_NAME,
    topic: DOMAIN_EVENTS_TOPIC,
    onMessage: async (value) => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(value) as unknown;
      } catch (error: unknown) {
        getLogger().error({ err: error }, 'Tracking consumer received invalid JSON');
        return;
      }

      let envelope;
      try {
        envelope = parseEventEnvelope(parsed);
      } catch (error: unknown) {
        getLogger().error({ err: error }, 'Tracking consumer received an invalid event envelope');
        return;
      }

      if (!TRACKED_EVENT_TYPES.has(envelope.event_type)) {
        return;
      }

      const orderId = readOrderId(envelope.payload.order_id, envelope.aggregate_id);
      if (!orderId) {
        getLogger().error(
          { event_id: envelope.event_id },
          'Tracking consumer received an event without a valid order id',
        );
        return;
      }

      const existing = await options.prisma.consumerInbox.findUnique({
        where: {
          consumerName_eventId: {
            consumerName: TRACKING_CONSUMER_NAME,
            eventId: envelope.event_id,
          },
        },
      });
      if (existing) {
        return;
      }

      await publishTrackingStatus({
        prisma: options.prisma,
        redis: options.redis,
        orderId,
      });
      await recordConsumerEvent(options.prisma, TRACKING_CONSUMER_NAME, envelope.event_id);
    },
  });
}
