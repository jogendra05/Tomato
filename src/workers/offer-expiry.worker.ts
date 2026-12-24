import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../config/env.js';
import { expireDueOffers } from '../modules/dispatch/expiry.service.js';
import { getLogger } from '../shared/observability/logger.js';

export function startOfferExpiryLoop(options: { prisma: PrismaClient; redis: Redis; env: Env }): {
  stop: () => Promise<void>;
} {
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> = Promise.resolve();

  const tick = async (): Promise<void> => {
    if (stopped) {
      return;
    }
    try {
      await expireDueOffers(options);
    } catch (error: unknown) {
      getLogger().error({ err: error }, 'Offer expiry tick failed');
    }
  };

  const schedule = (): void => {
    if (stopped) {
      return;
    }
    timer = setTimeout(() => {
      inFlight = tick().finally(() => {
        schedule();
      });
    }, options.env.OFFER_EXPIRY_POLL_MS);
  };

  inFlight = tick().finally(() => {
    schedule();
  });

  return {
    stop: async () => {
      stopped = true;
      if (timer) {
        clearTimeout(timer);
      }
      await inFlight;
    },
  };
}
