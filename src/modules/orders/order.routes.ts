import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { authenticate, requireRole } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { notifyOrderChanged } from '../tracking/notify.js';
import { attachOrderEta } from '../tracking/snapshot.service.js';
import { createOrderSchema, updateOrderStatusSchema } from './order.schema.js';
import { createOrder, getOrder, updateOrderStatus } from './order.service.js';
import { z } from 'zod';

const orderIdSchema = z.string().uuid();

function readIdempotencyKey(headerValue: string | undefined): string {
  const key = headerValue?.trim();
  if (!key || key.length > 128) {
    throw new AppError(422, 'VALIDATION_ERROR', 'Idempotency-Key header is required.');
  }
  return key;
}

export function createOrderRouter(options: {
  env: Env;
  prisma: PrismaClient;
  redis?: Redis;
}): Router {
  const router = Router();
  const auth = authenticate(options.env);

  router.post(
    '/',
    auth,
    requireRole('CUSTOMER'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const body = createOrderSchema.parse(req.body);
      const order = await createOrder(
        options.prisma,
        req.auth,
        readIdempotencyKey(req.header('idempotency-key')),
        body,
      );
      res.status(200).json(order);
    }),
  );

  router.get(
    '/:id',
    auth,
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const order = await getOrder(options.prisma, req.auth, orderIdSchema.parse(req.params.id));
      const tracked = options.redis
        ? await attachOrderEta(options.prisma, options.redis, options.env, order)
        : order;
      res.status(200).json(tracked);
    }),
  );

  router.post(
    '/:id/status',
    auth,
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const order = await updateOrderStatus(
        options.prisma,
        req.auth,
        orderIdSchema.parse(req.params.id),
        updateOrderStatusSchema.parse(req.body),
      );
      if (options.redis) {
        notifyOrderChanged(options.redis, order.id);
      }
      res.status(200).json(order);
    }),
  );

  return router;
}
