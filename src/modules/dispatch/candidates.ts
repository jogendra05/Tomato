import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { RIDER_GEO_KEY } from '../../infrastructure/redis/location-keys.js';
import { readRiderLastSeenMs } from '../../infrastructure/redis/location-update.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { isRiderLocationFresh } from '../riders/freshness.js';

export type NearbyCandidate = {
  riderId: string;
  distanceKm: number;
};

export async function findNearbyFreshRiders(options: {
  redis: Redis;
  prisma: PrismaClient;
  orderId: string;
  restaurantLat: number;
  restaurantLng: number;
  radiusKm: number;
  offlineSeconds: number;
  cooldownSeconds: number;
}): Promise<NearbyCandidate[]> {
  await connectRedis(options.redis);
  const raw = await options.redis.geosearch(
    RIDER_GEO_KEY,
    'FROMLONLAT',
    options.restaurantLng,
    options.restaurantLat,
    'BYRADIUS',
    options.radiusKm,
    'km',
    'ASC',
    'WITHDIST',
  );

  const nowMs = Date.now();
  const nearby: NearbyCandidate[] = [];
  if (!Array.isArray(raw)) {
    return nearby;
  }

  for (const entry of raw) {
    if (!Array.isArray(entry) || entry.length < 2) {
      continue;
    }
    const riderId = String(entry[0]);
    const distanceKm = Number(entry[1]);
    if (!riderId || !Number.isFinite(distanceKm)) {
      continue;
    }
    const lastSeenMs = await readRiderLastSeenMs(options.redis, riderId);
    if (lastSeenMs === null || !isRiderLocationFresh(lastSeenMs, nowMs, options.offlineSeconds)) {
      continue;
    }
    nearby.push({ riderId, distanceKm });
  }

  if (nearby.length === 0) {
    return [];
  }

  const cooldown = await options.prisma.$queryRaw<Array<{ rider_id: string }>>`
    SELECT DISTINCT rider_id
    FROM offers
    WHERE order_id = ${options.orderId}::uuid
      AND created_at > NOW() - (${options.cooldownSeconds} * INTERVAL '1 second')
  `;
  const cooled = new Set(cooldown.map((row) => row.rider_id));
  return nearby.filter((candidate) => !cooled.has(candidate.riderId));
}
