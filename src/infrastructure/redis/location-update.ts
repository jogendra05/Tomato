import type { Redis } from 'ioredis';
import { toRedisGeoPosition } from '../../shared/geo/coordinates.js';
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
local sequence = ARGV[4]

-- Lua numbers print only 14 digits, so sequences stay decimal strings: longer is larger, and
-- equal lengths compare digit by digit.
local stored = redis.call('HGET', locationKey, 'sequence')
if stored and not string.match(stored, '^%d+$') then
  -- Earlier versions stored large sequences in rounded form, such as 1.7981884392891e+15.
  stored = string.format('%.0f', tonumber(stored) or 0)
end
if sequence == '' then
  -- The rider sent none, so this ping follows the last one.
  sequence = string.format('%.0f', (tonumber(stored) or 0) + 1)
elseif stored and (#stored > #sequence or (#stored == #sequence and stored >= sequence)) then
  return {0, 0}
end

local time = redis.call('TIME')
local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)

redis.call('GEOADD', geoKey, ARGV[6], ARGV[5], riderId)
local previousMs = redis.call('ZSCORE', lastSeenKey, riderId) or ''
redis.call('ZADD', lastSeenKey, nowMs, riderId)
redis.call('HSET', locationKey, 'lat', lat, 'lng', lng, 'sequence', sequence, 'received_at_ms', string.format('%.0f', nowMs))

local payload = cjson.encode({
  rider_id = riderId,
  lat = tonumber(lat),
  lng = tonumber(lng),
  received_at_ms = nowMs
})
payload = string.sub(payload, 1, -2) .. ',"sequence":' .. sequence .. '}'
redis.call('PUBLISH', channel, payload)

return {1, nowMs, previousMs, sequence}
`;

export type LocationUpdateResult =
  | {
      accepted: true;
      receivedAtMs: number;
      /** Null for a rider who was not known, or removed after a long silence. */
      previousSeenMs: number | null;
      /** The rider's own number, or the next one if the ping had none. */
      sequence: number;
    }
  | { accepted: false };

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
  input: { riderId: string; lat: number; lng: number; sequence?: number },
): Promise<LocationUpdateResult> {
  const indexed = toRedisGeoPosition(input);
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
    input.sequence === undefined ? '' : String(input.sequence),
    String(indexed.lat),
    String(indexed.lng),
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

  const sequence = readNumeric(raw[3]);
  if (sequence === null) {
    throw new Error('Redis location script returned an unexpected sequence');
  }

  return { accepted: true, receivedAtMs, previousSeenMs: readNumeric(raw[2]), sequence };
}

export async function readRiderLastSeenMs(redis: Redis, riderId: string): Promise<number | null> {
  const score = await redis.zscore(RIDER_LAST_SEEN_KEY, riderId);
  if (score === null) {
    return null;
  }
  const parsed = Number(score);
  return Number.isFinite(parsed) ? parsed : null;
}
