import type { Redis } from 'ioredis';
import { getLogger } from '../../shared/observability/logger.js';
import { connectRedis } from '../redis/client.js';
import { WORKER_WAKE_CHANNEL } from '../redis/location-keys.js';

/**
 * Tells the worker that a request committed new work, so it does not have to poll PostgreSQL.
 * Only a hint: if it is lost, the worker's fallback poll finds the rows.
 */
export function publishWorkerWake(redis: Redis): void {
  connectRedis(redis)
    .then(() => redis.publish(WORKER_WAKE_CHANNEL, '1'))
    .catch((error: unknown) => {
      getLogger().warn({ err: error }, 'Worker wake-up not sent; the fallback poll finds the work');
    });
}

/** Also wakes on every (re)connect, because messages sent while disconnected are lost. */
export function subscribeWorkerWake(
  redis: Redis,
  onWake: () => void,
): { stop: () => Promise<void> } {
  const subscriber = redis.duplicate();
  subscriber.on('error', (error: unknown) => {
    getLogger().debug({ err: error }, 'Worker wake-up subscriber error');
  });
  subscriber.on('message', onWake);
  subscriber.on('ready', () => {
    subscriber.subscribe(WORKER_WAKE_CHANNEL).then(onWake, (error: unknown) => {
      getLogger().warn({ err: error }, 'Worker wake-up subscription failed; reconnecting');
      subscriber.disconnect(true);
    });
  });
  subscriber.connect().catch(() => {
    // The error is logged above and ioredis keeps reconnecting.
  });
  return {
    stop: async () => {
      subscriber.removeAllListeners('message');
      subscriber.disconnect();
      await Promise.resolve();
    },
  };
}
