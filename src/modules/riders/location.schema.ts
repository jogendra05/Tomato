import { z } from 'zod';
import { uuidText } from '../../shared/validation/text.js';
import {
  MAX_LONGITUDE,
  MIN_LONGITUDE,
  REDIS_GEO_MAX_LATITUDE,
  REDIS_GEO_MIN_LATITUDE,
} from '../../shared/geo/coordinates.js';

export const riderIdSchema = uuidText();

export const updateLocationSchema = z
  .object({
    lat: z.number().gte(REDIS_GEO_MIN_LATITUDE).lte(REDIS_GEO_MAX_LATITUDE),
    lng: z.number().gte(MIN_LONGITUDE).lte(MAX_LONGITUDE),
    sequence: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
  })
  .strict();

export type UpdateLocationRequest = z.infer<typeof updateLocationSchema>;
