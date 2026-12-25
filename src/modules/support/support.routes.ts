import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { z } from 'zod';
import type { Env } from '../../config/env.js';
import { authenticate, requireRole } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import type { SupportProvider } from './provider.js';
import { askSupport, listDelayAssessments } from './support.service.js';

export const askSchema = z.object({
  order_id: z.string().uuid(),
  question: z.string().trim().min(1).max(500),
});

export const delaysQuerySchema = z.object({
  reason_code: z
    .enum([
      'PAYMENT_PENDING',
      'RESTAURANT_PREPARATION',
      'RIDER_ASSIGNMENT',
      'RIDER_OFFLINE',
      'RIDER_TO_RESTAURANT',
      'DELIVERY_TRAVEL',
      'NOT_DELAYED',
      'UNKNOWN',
    ])
    .optional(),
  from: z.string().datetime().optional(),
  to: z.string().datetime().optional(),
  page: z.coerce.number().int().positive().default(1),
  page_size: z.coerce.number().int().positive().max(100).default(20),
});

export function createSupportRouter(options: {
  env: Env;
  prisma: PrismaClient;
  redis: Redis;
  provider?: SupportProvider;
}): Router {
  const router = Router();
  const auth = authenticate(options.env);

  router.post(
    '/ask',
    auth,
    requireRole('CUSTOMER', 'ADMIN'),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const body = askSchema.parse(req.body);
      const result = await askSupport({
        prisma: options.prisma,
        redis: options.redis,
        env: options.env,
        actor: req.auth,
        orderId: body.order_id,
        question: body.question,
        provider: options.provider,
      });
      res.status(200).json(result);
    }),
  );

  return router;
}

export function createOpsRouter(options: { env: Env; prisma: PrismaClient }): Router {
  const router = Router();
  const auth = authenticate(options.env);

  router.get(
    '/delays',
    auth,
    requireRole('ADMIN'),
    asyncHandler(async (req, res) => {
      const query = delaysQuerySchema.parse(req.query);
      const result = await listDelayAssessments({
        prisma: options.prisma,
        reasonCode: query.reason_code,
        from: query.from ? new Date(query.from) : undefined,
        to: query.to ? new Date(query.to) : undefined,
        page: query.page,
        pageSize: query.page_size,
      });
      res.status(200).json(result);
    }),
  );

  return router;
}
