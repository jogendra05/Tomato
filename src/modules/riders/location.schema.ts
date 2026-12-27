import { z } from 'zod';
import { uuidText } from '../../shared/validation/text.js';
import {
  MAX_LONGITUDE,
  MIN_LONGITUDE,
  REDIS_GEO_MAX_LATITUDE,
  REDIS_GEO_MIN_LATITUDE,
} from '../../shared/geo/coordinates.js';

export const riderIdSchema = uuidText();

/** Unknown fields are ignored, because rider apps often send more, such as speed or a timestamp. */
export const updateLocationSchema = z.object({
  lat: z.number().gte(REDIS_GEO_MIN_LATITUDE).lte(REDIS_GEO_MAX_LATITUDE),
  lng: z.number().gte(MIN_LONGITUDE).lte(MAX_LONGITUDE),
  // Without it, pings count in the order in which they arrive.
  sequence: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER).optional(),
});

export type UpdateLocationRequest = z.infer<typeof updateLocationSchema>;
