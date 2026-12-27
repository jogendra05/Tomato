import { Prisma } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { travelMinutes } from '../tracking/eta.js';
import { etaConfigFromEnv } from '../tracking/snapshot.service.js';
import { BATCH_TRIED, WAITS_FOR_RIDER } from './selection.js';
import type { ScoredRider } from './surge.js';

/**
 * Offers one rider can get for an order before an operator queues it again. Without a limit, a few
 * riders who ignore offers would keep an order circling for ever once their cooldown ends.
 */
export const MAX_OFFERS_PER_RIDER = 10;

/** An order whose row lock the caller holds, in the order of pickup. */
export type OrderToOffer = {
  orderId: string;
  offerId: string;
  round: number;
  /** Kilometres from the first pickup to this one. */
  extraPickupKm: number;
};

/**
 * The rider had this order too recently or too often. The wait grows with every offer they did not
 * take, so orders that nobody wants cannot keep a rider's places from new ones.
 */
export function offeredTooOften(
  env: Env,
  ids: { order: Prisma.Sql; rider: Prisma.Sql; round: Prisma.Sql },
): Prisma.Sql {
  return Prisma.sql`
    EXISTS (
      SELECT 1 FROM (
        SELECT MAX(created_at) AS latest,
          COUNT(*) FILTER (WHERE dispatch_round = ${ids.round}) AS offers
        FROM offers
        WHERE order_id = ${ids.order} AND rider_id = ${ids.rider}
      ) AS earlier
      WHERE earlier.offers >= ${MAX_OFFERS_PER_RIDER}
        OR earlier.latest > clock_timestamp()
          - (${env.DISPATCH_RIDER_COOLDOWN_SECONDS} * GREATEST(1, earlier.offers)
            * INTERVAL '1 second')
    )`;
}

/** Rider `r` may be offered all of these orders now. */
function mayReceiveOffers(
  orders: ReadonlyArray<{ orderId: string; round: number }>,
  env: Env,
): Prisma.Sql {
  return Prisma.sql`
    r.is_active AND u.is_active AND r.active_load + ${orders.length}::int <= r.capacity
    AND NOT EXISTS (
      SELECT 1
      FROM unnest(
        ${orders.map((order) => order.orderId)}::uuid[],
        ${orders.map((order) => order.round)}::int[]
      ) AS wanted(order_id, round)
      WHERE ${offeredTooOften(env, {
        order: Prisma.sql`wanted.order_id`,
        rider: Prisma.sql`r.user_id`,
        round: Prisma.sql`wanted.round`,
      })}
    )`;
}

/**
 * Reserves one place per order on the first free rider of the list and creates the offers, in one
 * statement. So there are offers for all the orders or for none, the number of full riders nearby
 * does not matter, and at most one rider row is locked. Riders with the fewest earlier offers for
 * these orders come first, so nobody is asked again while another free rider was not asked yet.
 * Returns the rider, or null.
 */
export async function reserveFirstRider(
  tx: Prisma.TransactionClient,
  options: {
    env: Env;
    orders: readonly OrderToOffer[];
    batchId: string | null;
    riders: readonly ScoredRider[];
    /**
     * False passes over riders another transaction is changing right now. If only those are left,
     * true waits for the first one, whose free place the UPDATE then checks again.
     */
    wait: boolean;
  },
): Promise<string | null> {
  const { env, orders, batchId, riders } = options;
  const eta = etaConfigFromEnv(env);
  const lock = options.wait ? Prisma.empty : Prisma.sql`FOR UPDATE OF r SKIP LOCKED`;
  const orderIds = orders.map((order) => order.orderId);
  // The route of a batch is only right for a rider without other stops.
  const idle = batchId ? Prisma.sql`AND active_load = 0` : Prisma.empty;
  const rows = await tx.$queryRaw<Array<{ rider_id: string }>>`
    WITH chosen AS (
      SELECT r.user_id, candidate.travel_minutes
      FROM unnest(
        ${riders.map((rider) => rider.id)}::uuid[],
        ${riders.map((rider) => travelMinutes(rider.distanceKm, eta))}::float8[]
      ) WITH ORDINALITY AS candidate(rider_id, travel_minutes, position)
      INNER JOIN riders r ON r.user_id = candidate.rider_id
      INNER JOIN users u ON u.id = r.user_id
      WHERE ${mayReceiveOffers(orders, env)} ${idle}
        AND NOT EXISTS (
          SELECT 1 FROM offers active
          WHERE active.order_id = ANY(${orderIds}::uuid[])
            AND active.status IN ('PENDING', 'ACCEPTED')
        )
      ORDER BY (
        SELECT COUNT(*) FROM offers earlier
        INNER JOIN unnest(
          ${orderIds}::uuid[],
          ${orders.map((order) => order.round)}::int[]
        ) AS wanted(order_id, round)
          ON earlier.order_id = wanted.order_id AND earlier.dispatch_round = wanted.round
        WHERE earlier.rider_id = r.user_id
      ), candidate.position
      LIMIT 1
      ${lock}
    ), reserved AS (
      UPDATE riders
      SET active_load = active_load + ${orders.length}::int
      WHERE user_id = (SELECT user_id FROM chosen)
        AND is_active
        AND active_load + ${orders.length}::int <= capacity ${idle}
      RETURNING user_id
    )
    INSERT INTO offers (
      id, order_id, rider_id, dispatch_round, status, created_at, expires_at,
      pickup_travel_minutes, batch_id, batch_position
    )
    SELECT wanted.offer_id, wanted.order_id, reserved.user_id, wanted.round,
      'PENDING', clock.now, clock.now + (${env.OFFER_TTL_SECONDS} * INTERVAL '1 second'),
      (SELECT travel_minutes FROM chosen) + wanted.extra_minutes,
      ${batchId}::uuid, CASE WHEN ${batchId}::uuid IS NOT NULL THEN wanted.position END
    FROM reserved, (SELECT clock_timestamp() AS now) AS clock,
      unnest(
        ${orders.map((order) => order.offerId)}::uuid[],
        ${orderIds}::uuid[],
        ${orders.map((order) => order.round)}::int[],
        ${orders.map((order) => travelMinutes(order.extraPickupKm, eta))}::float8[]
      ) WITH ORDINALITY AS wanted(offer_id, order_id, round, extra_minutes, position)
    RETURNING rider_id
  `;
  return rows[0]?.rider_id ?? null;
}

/** Tells apart "nobody is free", "someone took the slot first" and "already offered". */
export async function readReservationBlockers(
  tx: Prisma.TransactionClient,
  options: { env: Env; orderId: string; round: number; riders: ReadonlyArray<{ id: string }> },
): Promise<{ hasActiveOffer: boolean; hasFreeRider: boolean }> {
  const rows = await tx.$queryRaw<Array<{ has_active_offer: boolean; has_free_rider: boolean }>>`
    SELECT
      EXISTS (
        SELECT 1 FROM offers
        WHERE order_id = ${options.orderId}::uuid AND status IN ('PENDING', 'ACCEPTED')
      ) AS has_active_offer,
      EXISTS (
        SELECT 1 FROM riders r
        INNER JOIN users u ON u.id = r.user_id
        WHERE r.user_id = ANY(${options.riders.map((rider) => rider.id)}::uuid[])
          AND ${mayReceiveOffers([options], options.env)}
      ) AS has_free_rider
  `;
  return {
    hasActiveOffer: rows[0]?.has_active_offer ?? false,
    hasFreeRider: rows[0]?.has_free_rider ?? false,
  };
}

/**
 * Locks the first partner that still waits for a rider. The caller already holds one order lock, so
 * this never waits for another: two workers that choose each other's order cannot block each other.
 * Active offers are checked again by the reservation, whose snapshot is newer than this lock.
 */
export async function lockPartnerOrder(
  tx: Prisma.TransactionClient,
  orderIds: string[],
): Promise<{ id: string; dispatch_round: number; correlation_id: string | null } | null> {
  const rows = await tx.$queryRaw<
    Array<{ id: string; dispatch_round: number; correlation_id: string | null }>
  >`
    SELECT o.id, o.dispatch_round, (
      SELECT e.payload->>'correlation_id' FROM outbox_events e
      WHERE e.aggregate_id = o.id AND e.event_type = 'dispatch.requested'
      ORDER BY e.created_at DESC
      LIMIT 1
    ) AS correlation_id
    FROM unnest(${orderIds}::uuid[]) WITH ORDINALITY AS partner(id, position)
    INNER JOIN orders o ON o.id = partner.id
    WHERE ${WAITS_FOR_RIDER} AND NOT ${BATCH_TRIED}
    ORDER BY partner.position
    LIMIT 1
    FOR UPDATE OF o SKIP LOCKED
  `;
  return rows[0] ?? null;
}
