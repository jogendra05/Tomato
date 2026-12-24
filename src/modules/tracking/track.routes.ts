import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { z } from 'zod';
import type { Env } from '../../config/env.js';
import { authenticate } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import type { TrackingHub, TrackingListener } from './hub.js';
import { readRiderLocation } from './location-read.js';
import { buildTrackingSnapshot, loadAuthorizedTrackingOrder } from './snapshot.service.js';
import { writeSseEvent, writeSseHeaders, writeSseHeartbeat, writeTrackingEvent } from './sse.js';

const orderIdSchema = z.string().uuid();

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
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }

      const orderId = orderIdSchema.parse(req.params.id);
      const actor = req.auth;
      const order = await loadAuthorizedTrackingOrder(options.prisma, actor, orderId);

      try {
        await options.hub.start();
      } catch (error: unknown) {
        rethrowMappedError(error, {
          operation: 'tracking.subscribe',
          unavailableMessage: 'Order tracking is temporarily unavailable.',
        });
      }

      const listener: TrackingListener = {
        order,
        lastEtaMinutes: null,
        lastLocationSequence: null,
        lastRiderLocation: null,
        buffering: true,
        buffer: [],
        send: (event) => {
          if (!res.writableEnded) {
            writeTrackingEvent(res, event);
          }
        },
      };

      const unsubscribe = options.hub.subscribe(listener);
      let heartbeat: NodeJS.Timeout | undefined;
      let cleaned = false;

      const cleanup = (): void => {
        if (cleaned) {
          return;
        }
        cleaned = true;
        if (heartbeat) {
          clearInterval(heartbeat);
        }
        unsubscribe();
      };

      req.on('close', cleanup);
      res.on('close', cleanup);

      try {
        const { snapshot } = await buildTrackingSnapshot({
          prisma: options.prisma,
          redis: options.redis,
          env: options.env,
          actor,
          orderId,
        });

        listener.lastEtaMinutes = snapshot.eta_minutes;
        if (order.assignedRiderId) {
          const location = await readRiderLocation(options.redis, order.assignedRiderId);
          if (location) {
            listener.lastLocationSequence = location.sequence;
            listener.lastRiderLocation = {
              lat: location.lat,
              lng: location.lng,
              receivedAtMs: location.receivedAtMs,
              lastSeenMs: location.lastSeenMs,
            };
          }
        }

        writeSseHeaders(res);
        writeSseEvent(res, 'snapshot', snapshot);

        listener.buffering = false;
        const buffered = listener.buffer.splice(0, listener.buffer.length);
        for (const event of buffered) {
          writeTrackingEvent(res, event);
        }

        heartbeat = setInterval(() => {
          if (!res.writableEnded) {
            writeSseHeartbeat(res);
          }
        }, options.env.SSE_HEARTBEAT_SECONDS * 1000);
      } catch (error: unknown) {
        cleanup();
        throw error;
      }
    }),
  );

  return router;
}
