import type { Redis } from 'ioredis';
import { connectRedis } from './client.js';
import { RIDER_GEO_KEY, RIDER_LAST_SEEN_KEY, riderLocationKey } from './location-keys.js';

const BATCH_SIZE = 200;
/** Bounds one run. The next run continues with whatever is left. */
const MAX_BATCHES = 100;
/** The location hash holds the last sequence number, which rejects delayed pings until then. */
const LOCATION_RETENTION_MS = 24 * 60 * 60 * 1000;

// Both scripts check the age again at the moment of removal, so a rider who just pinged stays.
const REMOVE_OFFLINE_FROM_GEO_LUA = `
local time = redis.call('TIME')
local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
local removed = 0
for index = 2, #ARGV do
  local seen = redis.call('ZSCORE', KEYS[2], ARGV[index])
  if not seen or nowMs - tonumber(seen) > tonumber(ARGV[1]) then
    removed = removed + redis.call('ZREM', KEYS[1], ARGV[index])
  end
end
return removed
`;

const REMOVE_EXPIRED_LOCATION_LUA = `
local time = redis.call('TIME')
local nowMs = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
local seen = redis.call('ZSCORE', KEYS[1], ARGV[1])
if seen and nowMs - tonumber(seen) > tonumber(ARGV[2]) then
  redis.call('ZREM', KEYS[1], ARGV[1])
  redis.call('DEL', KEYS[2])
  return 1
end
return 0
`;

/**
 * Removes offline riders from the GEO index, so nearby searches stay small, and forgets riders
 * unseen for a day. Safe to repeat and to run in several workers.
 */
export async function cleanupRiderLocations(
  redis: Redis,
  options: { offlineSeconds: number },
): Promise<{ removedFromGeo: number; forgotten: number }> {
  await connectRedis(redis);
  let removedFromGeo = 0;
  let cursor = '0';
  for (let batch = 0; batch < MAX_BATCHES; batch += 1) {
    const [next, entries] = await redis.zscan(RIDER_GEO_KEY, cursor, 'COUNT', BATCH_SIZE);
    // ZSCAN returns members and scores in turn.
    const riderIds = entries.filter((_, index) => index % 2 === 0);
    if (riderIds.length > 0) {
      removedFromGeo += Number(
        await redis.eval(
          REMOVE_OFFLINE_FROM_GEO_LUA,
          2,
          RIDER_GEO_KEY,
          RIDER_LAST_SEEN_KEY,
          options.offlineSeconds * 1000,
          ...riderIds,
        ),
      );
    }
    cursor = next;
    if (cursor === '0') {
      break;
    }
  }

  const [seconds] = await redis.time();
  const expired = await redis.zrangebyscore(
    RIDER_LAST_SEEN_KEY,
    '-inf',
    Number(seconds) * 1000 - LOCATION_RETENTION_MS,
    'LIMIT',
    0,
    BATCH_SIZE,
  );
  let forgotten = 0;
  for (const riderId of expired) {
    forgotten += Number(
      await redis.eval(
        REMOVE_EXPIRED_LOCATION_LUA,
        2,
        RIDER_LAST_SEEN_KEY,
        riderLocationKey(riderId),
        riderId,
        LOCATION_RETENTION_MS,
      ),
    );
  }
  return { removedFromGeo, forgotten };
}
