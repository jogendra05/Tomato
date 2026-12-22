import { Router } from 'express';
import type { PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { AppError } from '../../shared/errors/app-error.js';
import { asyncHandler } from '../../shared/http/async-handler.js';
import { createEvalActorsRequestSchema } from './eval-actors.schema.js';
import { createEvalActors } from './eval-actors.service.js';

export function createEvalActorsRouter(options: { env: Env; prisma: PrismaClient }): Router {
  const router = Router();
  const requestSchema = createEvalActorsRequestSchema(options.env.EVAL_MAX_ACTORS_PER_REQUEST);

  router.post(
    '/actors',
    asyncHandler(async (req, res) => {
      if (!options.env.EVAL_ACTORS_ENABLED) {
        throw new AppError(404, 'EVAL_HOOK_DISABLED', 'The requested resource was not found.');
      }

      const parsed = requestSchema.parse(req.body);
      const actors = await createEvalActors(options.prisma, options.env, parsed);
      res.status(200).json(actors);
    }),
  );

  return router;
}
