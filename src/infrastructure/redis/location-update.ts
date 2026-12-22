import type { Redis } from 'ioredis';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  TRACKING_EVENTS_CHANNEL,
  riderLocationKey,
} from './location-keys.js';

export const LOCATION_UPDATE_LUA = `
local locationKey = KEYS[1]
local geoKey = KEYS[2]
local lastSeenKey = KEYS[3]
local channel = KEYS[4]
local riderId = ARGV[1]
local lat = ARGV[2]
local lng = ARGV[3]
local sequence = tonumber(ARGV[4])

local stored = redis.call('HGET', locationKey, 'sequence')
if stored ~= false and tonumber(stored) >= sequence then
  return {0, 0}
end

local time = redis.call('TIME')
local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)

redis.call('GEOADD', geoKey, lng, lat, riderId)
redis.call('ZADD', lastSeenKey, nowMs, riderId)
redis.call('HSET', locationKey, 'lat', lat, 'lng', lng, 'sequence', tostring(sequence), 'received_at_ms', tostring(nowMs))

local payload = cjson.encode({
  rider_id = riderId,
  lat = tonumber(lat),
  lng = tonumber(lng),
  sequence = sequence,
  received_at_ms = nowMs
})
redis.call('PUBLISH', channel, payload)

return {1, nowMs}
`;

export type LocationUpdateResult = { accepted: true; receivedAtMs: number } | { accepted: false };

function readNumeric(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'string' && value.length > 0) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

export async function applyLocationUpdate(
  redis: Redis,
  input: { riderId: string; lat: number; lng: number; sequence: number },
): Promise<LocationUpdateResult> {
  const raw = await redis.eval(
    LOCATION_UPDATE_LUA,
    4,
    riderLocationKey(input.riderId),
    RIDER_GEO_KEY,
    RIDER_LAST_SEEN_KEY,
    TRACKING_EVENTS_CHANNEL,
    input.riderId,
    String(input.lat),
    String(input.lng),
    String(input.sequence),
  );

  if (!Array.isArray(raw) || raw.length < 1) {
    throw new Error('Redis location script returned an unexpected result');
  }

  const acceptedFlag = readNumeric(raw[0]);
  if (acceptedFlag === 0) {
    return { accepted: false };
  }
  if (acceptedFlag !== 1) {
    throw new Error('Redis location script returned an unexpected result');
  }

  const receivedAtMs = readNumeric(raw[1]);
  if (receivedAtMs === null) {
    throw new Error('Redis location script returned an unexpected timestamp');
  }

  return { accepted: true, receivedAtMs };
}

export async function readRiderLastSeenMs(redis: Redis, riderId: string): Promise<number | null> {
  const score = await redis.zscore(RIDER_LAST_SEEN_KEY, riderId);
  if (score === null) {
    return null;
  }
  const parsed = Number(score);
  return Number.isFinite(parsed) ? parsed : null;
}
