import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { authenticate } from '../../shared/auth/middleware.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { loginSchema, signupSchema } from './auth.schema.js';
import { logIn, readCurrentUser, signUp } from './auth.service.js';

export function createAuthRouter(options: { env: Env; prisma: PrismaClient }): Router {
  const router = Router();

  router.post(
    '/signup',
    asyncHandler(async (req, res) => {
      res.status(201).json(await signUp(options, signupSchema.parse(req.body)));
    }),
  );

  router.post(
    '/login',
    asyncHandler(async (req, res) => {
      res.status(200).json(await logIn(options, loginSchema.parse(req.body)));
    }),
  );

  router.get(
    '/me',
    authenticate(options.env),
    asyncHandler(async (req, res) => {
      res.status(200).json({ user: await readCurrentUser(options.prisma, req.auth!.userId) });
    }),
  );

  return router;
}
