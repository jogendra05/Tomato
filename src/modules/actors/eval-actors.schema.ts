import { z } from 'zod';
import { POSTGRES_INT4_MAX } from '../../shared/database/limits.js';

/** Used when the request does not say where or how much. */
const DEFAULT_NEAR = { lat: 12.9716, lng: 77.5946 };
const DEFAULT_RIDER_CAPACITY = 2;

/** Missing counts mean none of that role. Unknown fields are ignored. */
export function createEvalActorsRequestSchema(maxActorsPerRequest: number) {
  const countSchema = z.number().int().nonnegative().max(maxActorsPerRequest).default(0);

  return z.object({
    riders: countSchema,
    restaurants: countSchema,
    customers: countSchema,
    near: z
      .object({
        lat: z.number().gte(-90).lte(90),
        lng: z.number().gte(-180).lte(180),
      })
      .default(DEFAULT_NEAR),
    rider_capacity: z
      .number()
      .int()
      .positive()
      .max(POSTGRES_INT4_MAX)
      .default(DEFAULT_RIDER_CAPACITY),
  });
}

export type EvalActorsRequest = z.infer<ReturnType<typeof createEvalActorsRequestSchema>>;

export type EvalActorsResponse = {
  riders: Array<{ id: string; token: string; capacity: number }>;
  restaurants: Array<{ id: string; token: string }>;
  customers: Array<{ id: string; token: string }>;
};
