import type { Redis } from 'ioredis';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { RIDER_GEO_KEY } from '../../infrastructure/redis/location-keys.js';
import { readRiderPresence } from '../../infrastructure/redis/rider-presence.js';
import { isRiderLocationFresh } from '../riders/freshness.js';

/** Bounds one dispatch. Far above the riders expected within one restaurant's radius. */
const MAX_CANDIDATES = 1000;

export type NearbyRider = { id: string; distanceKm: number };

/** Riders with a fresh location inside the radius, nearest first. PostgreSQL decides who is free. */
export async function findNearbyFreshRiders(options: {
  redis: Redis;
  restaurantLat: number;
  restaurantLng: number;
  radiusKm: number;
  offlineSeconds: number;
}): Promise<NearbyRider[]> {
  await connectRedis(options.redis);
  const nearby = (await options.redis.geosearch(
    RIDER_GEO_KEY,
    'FROMLONLAT',
    options.restaurantLng,
    options.restaurantLat,
    'BYRADIUS',
    options.radiusKm,
    'km',
    'ASC',
    'COUNT',
    MAX_CANDIDATES,
    'WITHDIST',
  )) as Array<[riderId: string, distanceKm: string]>;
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
  return fresh.map(([id, distanceKm]) => ({ id, distanceKm: Number(distanceKm) }));
}
