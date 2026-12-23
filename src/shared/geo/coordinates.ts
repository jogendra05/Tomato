/** Redis GEO / Web Mercator latitude limit used by GEOADD and GEORADIUS. */
export const REDIS_GEO_MIN_LATITUDE = -85.05112878;
export const REDIS_GEO_MAX_LATITUDE = 85.05112878;

export const MIN_LONGITUDE = -180;
export const MAX_LONGITUDE = 180;

export function isRedisGeoLatitude(lat: number): boolean {
  return lat >= REDIS_GEO_MIN_LATITUDE && lat <= REDIS_GEO_MAX_LATITUDE;
}

export function wrapLongitude(lng: number): number {
  if (lng >= MIN_LONGITUDE && lng <= MAX_LONGITUDE) {
    return lng;
  }

  const wrapped = ((((lng + MAX_LONGITUDE) % 360) + 360) % 360) - MAX_LONGITUDE;
  if (wrapped === MIN_LONGITUDE && lng > 0) {
    return MAX_LONGITUDE;
  }
  return wrapped;
}

export function normalizeGeneratedLatitude(lat: number): number {
  if (isRedisGeoLatitude(lat)) {
    return lat;
  }

  const max = REDIS_GEO_MAX_LATITUDE;
  const span = 2 * max;
  const period = 2 * span;
  let shifted = (((lat + max) % period) + period) % period;
  if (shifted > span) {
    shifted = period - shifted;
  }
  return shifted - max;
}
