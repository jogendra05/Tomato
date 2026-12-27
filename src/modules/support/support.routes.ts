import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { z } from 'zod';
import { RATE_LIMIT_WINDOW_MS } from '../../config/constants.js';
import type { Env } from '../../config/env.js';
import { authenticate, requireRole } from '../../shared/auth/middleware.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { createRateLimiter } from '../../shared/http/rate-limit.js';
import { getLogger } from '../../shared/observability/logger.js';
import { storableText, uuidText } from '../../shared/validation/text.js';
import { createSupportProvider, type SupportProvider } from './provider.js';
import { askSupport, findLatestOrderId, listDelayAssessments } from './support.service.js';

export const askSchema = z.object({
  /** Without it, a customer asks about the latest order. */
  order_id: uuidText().optional(),
  question: storableText(z.string().trim().min(1).max(500)),
});

/** Accepts the common names of the two fields. */
export function parseSupportQuestion(body: unknown): z.infer<typeof askSchema> {
  if (typeof body !== 'object' || body === null) {
    return askSchema.parse(body);
  }
  const fields = body as Record<string, unknown>;
  return askSchema.parse({
    order_id: fields.order_id ?? fields.orderId ?? undefined,
    question: fields.question ?? fields.message ?? fields.query,
  });
}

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
  from: z.string().datetime({ offset: true }).optional(),
  to: z.string().datetime({ offset: true }).optional(),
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
  const provider = createSupportProvider(options.env, options.provider);
  if (options.env.AI_ENABLED && !provider) {
    getLogger().warn(
      { provider: options.env.AI_PROVIDER },
      'AI support needs a known AI_PROVIDER, AI_API_KEY and AI_MODEL; using fixed answers',
    );
  }

  router.post(
    '/ask',
    auth,
    requireRole('CUSTOMER', 'ADMIN'),
    createRateLimiter({
      limit: options.env.SUPPORT_RATE_LIMIT_PER_MINUTE,
      windowMs: RATE_LIMIT_WINDOW_MS,
      clientKey: (req) => req.auth?.userId,
    }),
    asyncHandler(async (req, res) => {
      if (!req.auth) {
        throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
      }
      const body = parseSupportQuestion(req.body);
      const orderId = body.order_id ?? (await findLatestOrderId(options.prisma, req.auth));
      const result = await askSupport({
        prisma: options.prisma,
        redis: options.redis,
        env: options.env,
        actor: req.auth,
        orderId,
        question: body.question,
        provider,
      });
      res.status(200).json(result);
    }),
  );

  return router;
}

export function createOpsRouter(options: { env: Env; prisma: PrismaClient; redis: Redis }): Router {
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
        redis: options.redis,
        env: options.env,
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
