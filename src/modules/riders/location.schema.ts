import { z } from 'zod';

export const riderIdSchema = z.string().uuid();

export const updateLocationSchema = z
  .object({
    lat: z.number().gte(-90).lte(90),
    lng: z.number().gte(-180).lte(180),
    sequence: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
  })
  .strict();

export type UpdateLocationRequest = z.infer<typeof updateLocationSchema>;
