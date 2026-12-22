import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { processPaymentWebhook } from './webhook.service.js';

export function createPaymentWebhookRouter(options: { env: Env; prisma: PrismaClient }): Router {
  const router = Router();

  router.post(
    '/webhook',
    asyncHandler(async (req, res) => {
      if (!req.rawBody) {
        throw new AppError(400, 'MALFORMED_JSON', 'Request body is not valid JSON.');
      }
      const result = await processPaymentWebhook(
        options.prisma,
        options.env,
        req.rawBody,
        req.header('x-signature'),
      );
      res.status(200).json(result);
    }),
  );

  return router;
}
