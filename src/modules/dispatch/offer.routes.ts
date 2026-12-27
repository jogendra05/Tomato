import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { uuidText } from '../../shared/validation/text.js';
import type { Env } from '../../config/env.js';
import { authenticate, requireRole, requireSelf } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { notifyOrderChanged } from '../tracking/notify.js';
import { acceptRiderOffer, listRiderOffers, rejectRiderOffer } from './offer.service.js';
import { riderBecameFree } from './wake-waiting.js';

const riderIdSchema = uuidText();
const offerIdSchema = uuidText();

export function createRiderOfferRouter(options: {
  env: Env;
  prisma: PrismaClient;
  redis?: Redis;
}): Router {
  const router = Router();
  const auth = authenticate(options.env);
  const { redis } = options;
  const notify = (orderId: string): void => {
    if (redis) {
      notifyOrderChanged(redis, orderId);
    }
  };

  router.get(
    '/:id/offers',
    auth,
    requireRole('RIDER'),
    requireSelf('id'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const riderId = riderIdSchema.parse(req.params.id);
      const result = await listRiderOffers(options.prisma, riderId);
      res.status(200).json(result);
    }),
  );

  router.post(
    '/:id/offers/:offerId/accept',
    auth,
    requireRole('RIDER'),
    requireSelf('id'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const riderId = riderIdSchema.parse(req.params.id);
      const offerId = offerIdSchema.parse(req.params.offerId);
      const result = await acceptRiderOffer(options.prisma, riderId, offerId);
      notify(result.order_id);
      res.status(200).json(result);
    }),
  );

  router.post(
    '/:id/offers/:offerId/reject',
    auth,
    requireRole('RIDER'),
    requireSelf('id'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const riderId = riderIdSchema.parse(req.params.id);
      const offerId = offerIdSchema.parse(req.params.offerId);
      const result = await rejectRiderOffer(options.prisma, riderId, offerId, notify);
      if (redis) {
        riderBecameFree({ prisma: options.prisma, redis, env: options.env }, riderId);
      }
      res.status(200).json(result);
    }),
  );

  return router;
}
