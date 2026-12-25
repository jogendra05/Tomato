import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Kafka } from 'kafkajs';
import { startKafkaConsumer } from '../infrastructure/kafka/consumer.js';
import { TRACKING_EVENTS_CHANNEL } from '../infrastructure/redis/location-keys.js';
import { connectRedis } from '../infrastructure/redis/client.js';
import { readTrackedOrders } from '../modules/tracking/order-state.js';
import { parseDomainEvent } from '../shared/kafka/domain-event.js';
import { DOMAIN_EVENTS_TOPIC } from '../shared/kafka/topics.js';

export const TRACKING_CONSUMER_NAME = 'tomato-tracking';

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
  'dispatch.assignment_cleared',
  'order.picked_up',
  'order.delivered',
  'order.cancelled',
  'order.acceptance_expired',
  'dispatch.exhausted',
]);

/** Events handled with one read. Bounds the statement and the work repeated after a crash. */
const BATCH_SIZE = 100;

/** Publishes the current state of these orders, read in one statement. */
export async function publishTrackingStatus(options: {
  prisma: PrismaClient;
  redis: Redis;
  orderIds: string[];
}): Promise<void> {
  const orders = await readTrackedOrders(options.prisma, options.orderIds);
  if (orders.length === 0) {
    return;
  }
  await connectRedis(options.redis);
  const pipeline = options.redis.pipeline();
  for (const order of orders) {
    pipeline.publish(
      TRACKING_EVENTS_CHANNEL,
      JSON.stringify({
        type: 'status',
        order_id: order.id,
        status: order.status,
        dispatch_status: order.dispatchStatus,
        assigned_rider_id: order.assignedRiderId,
        sequence: order.sequence,
      }),
    );
  }
  for (const [error] of (await pipeline.exec()) ?? []) {
    if (error) {
      throw error;
    }
  }
}

/**
 * Sends order changes from Kafka to the API processes. It publishes the state in PostgreSQL, not
 * the event, so a batch needs one statement however long it is, and a relay that fell behind
 * catches up at once. A repeated event is harmless: clients drop a sequence they already have.
 */
export async function startTrackingRelay(options: {
  prisma: PrismaClient;
  redis: Redis;
  kafka: Kafka;
  /** Partitions handled at once. Each uses at most one database connection. */
  concurrency?: number;
}): Promise<{ stop: () => Promise<void> }> {
  return await startKafkaConsumer({
    kafka: options.kafka,
    groupId: TRACKING_CONSUMER_NAME,
    topic: DOMAIN_EVENTS_TOPIC,
    concurrency: options.concurrency,
    batchSize: BATCH_SIZE,
    onMessages: async (values) => {
      const orderIds = new Set<string>();
      for (const value of values) {
        const { envelope, orderId } = parseDomainEvent(value);
        if (TRACKED_EVENT_TYPES.has(envelope.event_type)) {
          orderIds.add(orderId);
        }
      }
      await publishTrackingStatus({ ...options, orderIds: [...orderIds] });
    },
  });
}
