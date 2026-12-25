import type { Redis } from 'ioredis';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { TRACKING_EVENTS_CHANNEL } from '../../infrastructure/redis/location-keys.js';
import { getLogger } from '../../shared/observability/logger.js';

/**
 * Tells every API process that an order changed. A process that has a stream open for it reads the
 * new state from PostgreSQL. This ends location sharing at once, even while Kafka is down or
 * behind. Only a hint: if it is lost, the tracking relay delivers the same state.
 */
export function notifyOrderChanged(redis: Redis, orderId: string): void {
  connectRedis(redis)
    .then(() =>
      redis.publish(
        TRACKING_EVENTS_CHANNEL,
        JSON.stringify({ type: 'changed', order_id: orderId }),
      ),
    )
    .catch((error: unknown) => {
      getLogger().warn({ err: error, order_id: orderId }, 'Tracking hint not sent; Kafka delivers');
    });
}
