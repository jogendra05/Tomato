import { Prisma, type PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { publishWorkerWake } from '../../infrastructure/outbox/wake.js';
import { getLogger } from '../../shared/observability/logger.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { EARTH_RADIUS_KM } from '../tracking/eta.js';
import { readRiderLocation } from '../tracking/location-read.js';
import { MAX_OFFERS_PER_RIDER } from './reservation.js';
import { isNear, WAITS_FOR_RIDER } from './selection.js';

type WakeOptions = { prisma: PrismaClient; redis: Redis; env: Env };

/** Rider may not be offered order `o` now: the same limits as in the reservation. */
function declinedTooOften(env: Env, riderId: string): Prisma.Sql {
  return Prisma.sql`(
    EXISTS (
      SELECT 1 FROM offers recent
      WHERE recent.order_id = o.id AND recent.rider_id = ${riderId}::uuid
        AND recent.created_at >
          clock_timestamp() - (${env.DISPATCH_RIDER_COOLDOWN_SECONDS} * INTERVAL '1 second')
    ) OR (
      SELECT COUNT(*) FROM offers earlier
      WHERE earlier.order_id = o.id AND earlier.rider_id = ${riderId}::uuid
        AND earlier.dispatch_round = o.dispatch_round
    ) >= ${MAX_OFFERS_PER_RIDER}
  )`;
}

/**
 * A rider came online or got a free place. Brings forward the pending retry of the orders nearby
 * that have waited longest, one per free place. It is the retry that exists already, marked as
 * early, so an order never has two, and a search that finds nobody leaves its plan unchanged.
 * Exhausted orders stay with their operator. Returns how many orders are searched again now.
 */
export async function wakeWaitingOrders(options: WakeOptions, riderId: string): Promise<number> {
  const { prisma, redis, env } = options;
  const rider = await readRiderLocation(redis, riderId);
  if (!rider || !isRiderLocationFresh(rider.lastSeenMs, Date.now(), env.RIDER_OFFLINE_SECONDS)) {
    return 0;
  }
  const woken = await prisma.$executeRaw`
    WITH pending AS (
      SELECT e.id
      FROM orders o
      INNER JOIN restaurants re ON re.user_id = o.restaurant_id
      -- Joined before the limit, so that riders who become free together wake different orders. An
      -- event that is already due, taken or superseded does not match.
      INNER JOIN outbox_events e ON e.aggregate_id = o.id
        AND e.event_type = 'dispatch.requested'
        AND e.published_at IS NULL AND e.dead_lettered_at IS NULL AND e.locked_by IS NULL
        AND e.available_at = o.next_dispatch_at
      WHERE ${WAITS_FOR_RIDER} AND o.dispatch_status = 'WAITING_FOR_RIDER'
        AND e.available_at > NOW()
        AND ${isNear(rider, env.DISPATCH_RADIUS_KM)}
        AND 2 * ${EARTH_RADIUS_KM}::float8 * ASIN(LEAST(1, SQRT(
          POWER(SIN(RADIANS(re.lat - ${rider.lat}::float8) / 2), 2)
          + COS(RADIANS(re.lat)) * COS(RADIANS(${rider.lat}::float8))
            * POWER(SIN(RADIANS(re.lng - ${rider.lng}::float8) / 2), 2)
        ))) <= ${env.DISPATCH_RADIUS_KM}::float8
        AND NOT ${declinedTooOften(env, riderId)}
      ORDER BY o.ready_at, o.id
      LIMIT COALESCE((
        SELECT GREATEST(0, r.capacity - r.active_load)
        FROM riders r
        INNER JOIN users u ON u.id = r.user_id
        WHERE r.user_id = ${riderId}::uuid AND r.is_active AND u.is_active
      ), 0)
      FOR UPDATE OF e SKIP LOCKED
    )
    UPDATE outbox_events e
    SET available_at = NOW(), payload = jsonb_set(e.payload, '{payload,early}', 'true')
    FROM pending
    WHERE e.id = pending.id
  `;
  if (woken > 0) {
    publishWorkerWake(redis);
    getLogger().info({ rider_id: riderId, orders: woken }, 'Dispatch: waiting orders woken');
  }
  return woken;
}

/** For callers that do not wait. Only a hint: if it is lost, the planned retry finds the rider. */
export function riderBecameFree(options: WakeOptions, riderId: string): void {
  wakeWaitingOrders(options, riderId).catch((error: unknown) => {
    getLogger().warn({ err: error, rider_id: riderId }, 'Waiting orders were not woken');
  });
}
