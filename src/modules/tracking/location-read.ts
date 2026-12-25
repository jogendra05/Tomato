import type { Redis } from 'ioredis';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { riderLocationKey } from '../../infrastructure/redis/location-keys.js';
import { readRiderLastSeenMs } from '../../infrastructure/redis/location-update.js';

export type RiderLocationSnapshot = {
  lat: number;
  lng: number;
  sequence: number;
  receivedAtMs: number;
  lastSeenMs: number;
};

function readNumber(value: string | undefined): number | null {
  if (value === undefined || value.length === 0) {
    return null;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

export async function readRiderLocation(
  redis: Redis,
  riderId: string,
): Promise<RiderLocationSnapshot | null> {
  await connectRedis(redis);
  const [hash, lastSeenMs] = await Promise.all([
    redis.hgetall(riderLocationKey(riderId)),
    readRiderLastSeenMs(redis, riderId),
  ]);

  const lat = readNumber(hash.lat);
  const lng = readNumber(hash.lng);
  const sequence = readNumber(hash.sequence);
  const receivedAtMs = readNumber(hash.received_at_ms);
  if (lat === null || lng === null || sequence === null || receivedAtMs === null) {
    return null;
  }

  return {
    lat,
    lng,
    sequence,
    receivedAtMs,
    lastSeenMs: lastSeenMs ?? receivedAtMs,
  };
}
