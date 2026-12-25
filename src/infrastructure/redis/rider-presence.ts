import type { Redis } from 'ioredis';
import { RIDER_LAST_SEEN_KEY, RIDER_OBSERVATION_KEY } from './location-keys.js';

/** A longer silence means pings may have been lost, so the observation starts again. */
const OBSERVATION_MAX_GAP_MS = 10_000;

const PRESENCE_LUA = `
local time = redis.call('TIME')
local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
local now = string.format('%.0f', nowMs)
local since = redis.call('HGET', KEYS[2], 'since')
local last = redis.call('HGET', KEYS[2], 'last')

if ARGV[1] == 'observe' then
  if not since or not last or nowMs - tonumber(last) > tonumber(ARGV[2]) then
    since = now
  end
  redis.call('HSET', KEYS[2], 'since', since, 'last', now)
end

local result = {now, since or now}
for index = 3, #ARGV do
  result[index] = redis.call('ZSCORE', KEYS[1], ARGV[index]) or ''
end
return result
`;

export type RiderPresence = {
  nowMs: number;
  /** Start of the period in which Redis was reachable and kept its data. */
  observedSinceMs: number;
  lastSeenMs: ReadonlyMap<string, number>;
};

async function runPresenceScript(
  redis: Redis,
  mode: 'observe' | 'read',
  riderIds: readonly string[],
): Promise<RiderPresence> {
  const raw = (await redis.eval(
    PRESENCE_LUA,
    2,
    RIDER_LAST_SEEN_KEY,
    RIDER_OBSERVATION_KEY,
    mode,
    String(OBSERVATION_MAX_GAP_MS),
    ...riderIds,
  )) as unknown;
  if (!Array.isArray(raw) || raw.length !== riderIds.length + 2) {
    throw new Error('Redis presence script returned an unexpected result');
  }
  const lastSeenMs = new Map<string, number>();
  riderIds.forEach((riderId, index) => {
    const score = String(raw[index + 2]);
    if (score.length > 0) {
      lastSeenMs.set(riderId, Number(score));
    }
  });
  return { nowMs: Number(raw[0]), observedSinceMs: Number(raw[1]), lastSeenMs };
}

/** Reads last-seen times and the Redis clock in one step. */
export async function readRiderPresence(
  redis: Redis,
  riderIds: readonly string[],
): Promise<RiderPresence> {
  return await runPresenceScript(redis, 'read', riderIds);
}

/** Like `readRiderPresence`, and also records that the worker is still watching Redis. */
export async function observeRiderPresence(
  redis: Redis,
  riderIds: readonly string[] = [],
): Promise<RiderPresence> {
  return await runPresenceScript(redis, 'observe', riderIds);
}

/**
 * Starts the observation again because a ping was refused through no fault of the rider. Without
 * this, a PostgreSQL outage would make every rider look silent while Redis works.
 */
export async function restartRiderObservation(redis: Redis): Promise<void> {
  await redis.hdel(RIDER_OBSERVATION_KEY, 'since');
}

/**
 * A rider counts as offline only after a full window in which Redis could have received their
 * pings. After a Redis restart or outage, old or missing data proves nothing about the rider.
 */
export function isRiderOffline(
  presence: RiderPresence,
  riderId: string,
  offlineSeconds: number,
): boolean {
  const windowMs = offlineSeconds * 1000;
  if (presence.nowMs - presence.observedSinceMs <= windowMs) {
    return false;
  }
  const lastSeenMs = presence.lastSeenMs.get(riderId);
  return lastSeenMs === undefined || presence.nowMs - lastSeenMs > windowMs;
}
