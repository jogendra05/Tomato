import type { Redis } from 'ioredis';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { RIDER_GEO_KEY } from '../../infrastructure/redis/location-keys.js';
import { readRiderPresence } from '../../infrastructure/redis/rider-presence.js';
import { toRedisGeoPosition } from '../../shared/geo/coordinates.js';
import type { Coordinates } from '../tracking/eta.js';
import { isRiderLocationFresh } from '../riders/freshness.js';

/** Bounds one dispatch. Far above the riders expected within one restaurant's radius. */
const MAX_CANDIDATES = 1000;

export type NearbyRider = { id: string; distanceKm: number; position: Coordinates };

/** Riders with a fresh location inside the radius, nearest first. PostgreSQL decides who is free. */
export async function findNearbyFreshRiders(options: {
  redis: Redis;
  restaurantLat: number;
  restaurantLng: number;
  radiusKm: number;
  offlineSeconds: number;
}): Promise<NearbyRider[]> {
  await connectRedis(options.redis);
  const center = toRedisGeoPosition({ lat: options.restaurantLat, lng: options.restaurantLng });
  const nearby = (await options.redis.geosearch(
    RIDER_GEO_KEY,
    'FROMLONLAT',
    center.lng,
    center.lat,
    'BYRADIUS',
    options.radiusKm,
    'km',
    'ASC',
    'COUNT',
    MAX_CANDIDATES,
    'WITHCOORD',
    'WITHDIST',
  )) as Array<[riderId: string, distanceKm: string, position: [lng: string, lat: string]]>;
  if (nearby.length === 0) {
    return [];
  }

  const presence = await readRiderPresence(
    options.redis,
    nearby.map(([riderId]) => riderId),
  );
  const fresh = nearby.filter(([riderId]) => {
    const lastSeenMs = presence.lastSeenMs.get(riderId);
    return (
      lastSeenMs !== undefined &&
      isRiderLocationFresh(lastSeenMs, presence.nowMs, options.offlineSeconds)
    );
  });
  return fresh.map(([id, distanceKm, [lng, lat]]) => ({
    id,
    distanceKm: Number(distanceKm),
    position: { lat: Number(lat), lng: Number(lng) },
  }));
}
