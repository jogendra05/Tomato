import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { authenticate, requireRole, requireSelf } from '../../shared/auth/middleware.js';
import { riderBecameFree } from '../dispatch/wake-waiting.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { riderIdSchema, updateLocationSchema } from './location.schema.js';
import { updateRiderLocation } from './location.service.js';

export function createRiderLocationRouter(options: {
  env: Env;
  prisma: PrismaClient;
  redis: Redis;
}): Router {
  const router = Router();
  const auth = authenticate(options.env);

  router.post(
    '/:id/location',
    auth,
    requireRole('RIDER'),
    requireSelf('id'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const riderId = riderIdSchema.parse(req.params.id);
      const body = updateLocationSchema.parse(req.body);
      const result = await updateRiderLocation(options.prisma, options.redis, riderId, body, {
        statusCacheSeconds: options.env.RIDER_STATUS_CACHE_SECONDS,
        offlineSeconds: options.env.RIDER_OFFLINE_SECONDS,
        onOnline: () => riderBecameFree(options, riderId),
      });
      res.status(200).json(result);
    }),
  );

  return router;
}
