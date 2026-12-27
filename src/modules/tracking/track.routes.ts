import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { uuidText } from '../../shared/validation/text.js';
import type { Env } from '../../config/env.js';
import { authenticate } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import type { TrackingHub, TrackingSubscription } from './hub.js';
import { buildTrackingSnapshot } from './snapshot.service.js';
import {
  endSse,
  writeSseEvent,
  writeSseHeaders,
  writeSseHeartbeat,
  writeTrackingEvent,
} from './sse.js';

const orderIdSchema = uuidText();
/** Longest delay a Node.js timer accepts, about 24 days. */
const MAX_TIMER_MS = 2 ** 31 - 1;

export function createTrackingRouter(options: {
  env: Env;
  prisma: PrismaClient;
  redis: Redis;
  hub: TrackingHub;
}): Router {
  const router = Router();
  const auth = authenticate(options.env);

  router.get(
    '/:id/track',
    auth,
    asyncHandler(async (req, res) => {
      if (!req.auth || req.authExpiresAtMs === undefined) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const orderId = orderIdSchema.parse(req.params.id);
      const actor = req.auth;

      let subscription: TrackingSubscription | undefined;
      let heartbeat: NodeJS.Timeout | undefined;
      let expiry: NodeJS.Timeout | undefined;
      let gone = req.socket.destroyed;
      const cleanup = (): void => {
        gone = true;
        clearInterval(heartbeat);
        clearTimeout(expiry);
        subscription?.unsubscribe();
      };
      // Registered before anything waits, because a client can leave at any moment.
      res.on('close', cleanup);
      if (gone) {
        return;
      }

      try {
        if (req.method === 'HEAD') {
          // Express sends HEAD here too. It gets the same checks and headers, but no open stream.
          await buildTrackingSnapshot({
            prisma: options.prisma,
            redis: options.redis,
            env: options.env,
            actor,
            orderId,
          });
          writeSseHeaders(res);
          res.end();
          return;
        }
        await options.hub.start().catch((error: unknown) =>
          rethrowMappedError(error, {
            operation: 'tracking.subscribe',
            unavailableMessage: 'Order tracking is temporarily unavailable.',
          }),
        );
        if (gone) {
          return;
        }
        // Subscribed before the snapshot is read, so no change can fall between the two.
        subscription = options.hub.subscribe({
          orderId,
          actor,
          send: (event) => writeTrackingEvent(res, event),
          end: () => endSse(res),
        });
        const { order, location, snapshot } = await buildTrackingSnapshot({
          prisma: options.prisma,
          redis: options.redis,
          env: options.env,
          actor,
          orderId,
        });
        if (gone) {
          return;
        }

        writeSseHeaders(res);
        writeSseEvent(res, 'snapshot', snapshot);
        heartbeat = setInterval(
          () => writeSseHeartbeat(res),
          options.env.SSE_HEARTBEAT_SECONDS * 1000,
        );
        expiry = setTimeout(
          () => endSse(res),
          Math.min(MAX_TIMER_MS, Math.max(0, req.authExpiresAtMs - Date.now())),
        );
        subscription.activate({ order, location, etaMinutes: snapshot.eta_minutes });
      } catch (error: unknown) {
        cleanup();
        throw error;
      }
    }),
  );

  return router;
}
