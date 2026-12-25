import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../config/env.js';
import {
  expireDueOffers,
  needsClearing,
  tryObserveRiders,
  type ActiveOffer,
} from '../modules/dispatch/expiry.service.js';
import { getLogger } from '../shared/observability/logger.js';

/** Keeps the observation period unbroken while a slow database pass is running. */
const OBSERVE_INTERVAL_MS = 2000;
const FAILURE_DELAY_BASE_MS = 1000;
const FAILURE_DELAY_MAX_MS = 30_000;

export type OfferExpiryHandle = {
  /** A new offer may exist. Safe to call at any rate. */
  wake: () => void;
  stop: () => Promise<void>;
};

/**
 * Expires offers and clears riders who went offline. Active offers are kept in memory and compared
 * with the clock and Redis on every tick. PostgreSQL is read only when that shows work to do, when
 * woken, or after WORKER_IDLE_POLL_SECONDS, which also finds offers created by another worker.
 */
export function startOfferExpiryLoop(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  /** Cleared offers wrote new outbox events. */
  onCleared?: () => void;
}): OfferExpiryHandle {
  const { env, redis } = options;
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> = Promise.resolve();
  let watched: ActiveOffer[] = [];
  let stale = true;
  let nextPassMs = 0;
  let failures = 0;
  let passFailed = false;
  let observing: Promise<unknown> | undefined;

  const pass = async (): Promise<void> => {
    stale = false;
    passFailed = false;
    let failed = true;
    try {
      const result = await expireDueOffers(options);
      watched = result.active;
      failed = result.failed > 0;
      if (result.cleared > 0) {
        // Whatever was not cleared after all must be watched again.
        stale = true;
        options.onCleared?.();
      }
    } catch (error: unknown) {
      getLogger().error({ err: error }, 'Offer expiry pass failed');
      passFailed = true;
      stale = true;
    }
    failures = failed ? failures + 1 : 0;
    nextPassMs = failed
      ? Date.now() + Math.min(FAILURE_DELAY_MAX_MS, FAILURE_DELAY_BASE_MS * 2 ** (failures - 1))
      : Date.now() + env.WORKER_IDLE_POLL_SECONDS * 1000;
  };

  const tick = async (): Promise<void> => {
    // Only a failed pass makes everything wait. If single offers failed, they are tried again at
    // nextPassMs, or sooner when another offer is due.
    if (passFailed && Date.now() < nextPassMs) {
      return;
    }
    let due = stale || Date.now() >= nextPassMs;
    if (!due && watched.length > 0) {
      const presence = await tryObserveRiders(redis, [
        ...new Set(watched.map((offer) => offer.riderId)),
      ]);
      due = watched.some((offer) => needsClearing(offer, presence, env));
    }
    if (due) {
      await pass();
    }
  };

  const run = (): void => {
    inFlight = tick().finally(() => {
      if (!stopped) {
        timer = setTimeout(run, env.OFFER_EXPIRY_POLL_MS);
      }
    });
  };

  const observeTimer = setInterval(() => {
    observing ??= tryObserveRiders(redis, []).finally(() => {
      observing = undefined;
    });
  }, OBSERVE_INTERVAL_MS);
  run();

  return {
    wake: () => {
      stale = true;
    },
    stop: async () => {
      stopped = true;
      clearInterval(observeTimer);
      clearTimeout(timer);
      await Promise.all([inFlight, observing]);
    },
  };
}
