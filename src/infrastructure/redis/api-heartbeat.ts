import type { Redis } from 'ioredis';
import { getLogger } from '../../shared/observability/logger.js';
import { connectRedis } from './client.js';
import { reportApiAlive } from './rider-presence.js';

const HEARTBEAT_MS = 2000;

/**
 * Lets the worker tell an API outage from a silent rider. If the reports stop, the worker judges
 * nobody offline until an API has been back for a full offline window.
 */
export function createApiHeartbeat(redis: Redis): {
  start: () => void;
  stop: () => Promise<void>;
} {
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> | undefined;
  const beat = (): void => {
    inFlight ??= connectRedis(redis)
      .then(() => reportApiAlive(redis))
      .catch((error: unknown) => {
        getLogger().debug({ err: error }, 'API heartbeat not stored');
      })
      .finally(() => {
        inFlight = undefined;
      });
  };
  return {
    start: () => {
      beat();
      timer = setInterval(beat, HEARTBEAT_MS);
      timer.unref();
    },
    stop: async () => {
      clearInterval(timer);
      await inFlight;
    },
  };
}
