import { z } from 'zod';
import { POSTGRES_INT4_MAX } from '../../shared/database/limits.js';

export function createEvalActorsRequestSchema(maxActorsPerRequest: number) {
  const countSchema = z.number().int().nonnegative().max(maxActorsPerRequest);

  return z
    .object({
      riders: countSchema,
      restaurants: countSchema,
      customers: countSchema,
      near: z
        .object({
          lat: z.number().gte(-90).lte(90),
          lng: z.number().gte(-180).lte(180),
        })
        .strict(),
      rider_capacity: z.number().int().positive().max(POSTGRES_INT4_MAX),
    })
    .strict();
}

export type EvalActorsRequest = z.infer<ReturnType<typeof createEvalActorsRequestSchema>>;

export type EvalActorsResponse = {
  riders: Array<{ id: string; token: string; capacity: number }>;
  restaurants: Array<{ id: string; token: string }>;
  customers: Array<{ id: string; token: string }>;
};
