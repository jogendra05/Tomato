import { randomUUID } from 'node:crypto';
import { Prisma, type PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { isApiSilent } from '../../infrastructure/redis/rider-presence.js';
import type { Env } from '../../config/env.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { getLogger } from '../../shared/observability/logger.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { alertOperations, markForAttention } from '../orders/attention.js';
import { notifyOrderChanged } from '../tracking/notify.js';
import { etaConfigFromEnv } from '../tracking/snapshot.service.js';
import { travelMinutes } from '../tracking/eta.js';
import { dispatchRetryDelayMs } from './backoff.js';
import { findNearbyFreshRiders, type NearbyRider } from './candidates.js';

export const DISPATCH_CONSUMER_NAME = 'tomato-dispatch';

const CONTENTION_RETRY_MS = 1000;
/** Such a retry is not counted: without Redis or an API, no rider can be found. */
const OUTAGE_RETRY_MS = 10_000;
/**
 * Offers one rider can get for an order before an operator queues it again. Without a limit, a few
 * riders who ignore offers would keep an order circling for ever once their cooldown ends.
 */
const MAX_OFFERS_PER_RIDER = 3;

type OrderState = {
  status: string;
  payment_status: string;
  dispatch_status: string;
  assigned_rider_id: string | null;
};

type LockedOrder = OrderState & { dispatch_round: number; dispatch_attempt_count: number };

type DispatchInput = {
  prisma: PrismaClient;
  env: Env;
  orderId: string;
  /** Kafka event being handled. Recorded in the same transaction, so a replay changes nothing. */
  eventId?: string;
};

function isDispatchable(order: OrderState | undefined): order is OrderState {
  return (
    order?.status === 'READY' &&
    order.payment_status === 'SUCCEEDED' &&
    // Only an operator starts dispatch again, which changes this status first.
    order.dispatch_status !== 'EXHAUSTED' &&
    order.assigned_rider_id === null
  );
}

/**
 * Locks the order, then checks that it still needs a rider and that this event is new. Returns
 * null when there is nothing to do.
 */
async function lockOrderForDispatch(
  tx: Prisma.TransactionClient,
  options: DispatchInput,
): Promise<LockedOrder | null> {
  const rows = await tx.$queryRaw<LockedOrder[]>`
    SELECT status::text, payment_status::text, dispatch_status::text, assigned_rider_id,
      dispatch_round, dispatch_attempt_count
    FROM orders
    WHERE id = ${options.orderId}::uuid
    FOR UPDATE
  `;
  const order = rows[0];
  if (!isDispatchable(order)) {
    return null;
  }
  if (options.eventId) {
    const recorded = await tx.$executeRaw`
      INSERT INTO consumer_inbox (consumer_name, event_id)
      VALUES (${DISPATCH_CONSUMER_NAME}, ${options.eventId}::uuid)
      ON CONFLICT DO NOTHING
    `;
    if (recorded === 0) {
      return null;
    }
  }
  return order;
}

/** This order may be offered to rider `r` now. */
function mayReceiveOffer(options: DispatchInput & { round: number }): Prisma.Sql {
  return Prisma.sql`
    r.is_active AND u.is_active AND r.active_load < r.capacity
    AND NOT EXISTS (
      SELECT 1 FROM offers recent
      WHERE recent.order_id = ${options.orderId}::uuid
        AND recent.rider_id = r.user_id
        AND recent.created_at >
          clock_timestamp() - (${options.env.DISPATCH_RIDER_COOLDOWN_SECONDS} * INTERVAL '1 second')
    )
    AND (
      SELECT COUNT(*) FROM offers earlier
      WHERE earlier.order_id = ${options.orderId}::uuid
        AND earlier.rider_id = r.user_id
        AND earlier.dispatch_round = ${options.round}
    ) < ${MAX_OFFERS_PER_RIDER}`;
}

/**
 * Reserves one slot on the nearest free rider and creates the offer, in one statement, so the
 * number of full riders nearby does not matter and at most one rider row is locked. The caller
 * holds the order lock.
 */
async function reserveNearestRider(
  tx: Prisma.TransactionClient,
  options: DispatchInput & {
    offerId: string;
    round: number;
    riders: NearbyRider[];
    wait: boolean;
  },
): Promise<string | null> {
  // First pass over riders another transaction is changing right now. If only those are left, the
  // second call waits for the nearest one, whose free slot the UPDATE then checks again.
  const lock = options.wait ? Prisma.empty : Prisma.sql`FOR UPDATE OF r SKIP LOCKED`;
  const rows = await tx.$queryRaw<Array<{ rider_id: string }>>`
    WITH nearest AS (
      SELECT r.user_id, candidate.travel_minutes
      FROM unnest(
        ${options.riders.map((rider) => rider.id)}::uuid[],
        ${options.riders.map((rider) => travelMinutes(rider.distanceKm, etaConfigFromEnv(options.env)))}::float8[]
      ) WITH ORDINALITY AS candidate(rider_id, travel_minutes, position)
      INNER JOIN riders r ON r.user_id = candidate.rider_id
      INNER JOIN users u ON u.id = r.user_id
      WHERE ${mayReceiveOffer(options)}
        AND NOT EXISTS (
          SELECT 1 FROM offers active
          WHERE active.order_id = ${options.orderId}::uuid
            AND active.status IN ('PENDING', 'ACCEPTED')
        )
      ORDER BY candidate.position
      LIMIT 1
      ${lock}
    ), reserved AS (
      UPDATE riders
      SET active_load = active_load + 1
      WHERE user_id = (SELECT user_id FROM nearest)
        AND is_active
        AND active_load < capacity
      RETURNING user_id
    )
    INSERT INTO offers (
      id, order_id, rider_id, dispatch_round, status, created_at, expires_at,
      pickup_travel_minutes
    )
    SELECT ${options.offerId}::uuid, ${options.orderId}::uuid, reserved.user_id, ${options.round},
      'PENDING', clock.now, clock.now + (${options.env.OFFER_TTL_SECONDS} * INTERVAL '1 second'),
      (SELECT travel_minutes FROM nearest)
    FROM reserved, (SELECT clock_timestamp() AS now) AS clock
    RETURNING rider_id
  `;
  return rows[0]?.rider_id ?? null;
}

/** Tells apart "nobody is free", "someone took the slot first" and "already offered". */
async function readReservationBlockers(
  tx: Prisma.TransactionClient,
  options: DispatchInput & { round: number; riders: NearbyRider[] },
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
          AND ${mayReceiveOffer(options)}
      ) AS has_free_rider
  `;
  return {
    hasActiveOffer: rows[0]?.has_active_offer ?? false,
    hasFreeRider: rows[0]?.has_free_rider ?? false,
  };
}

/**
 * Stores the next attempt as a delayed outbox event, so it survives any crash. A counted attempt
 * uses up one of DISPATCH_RETRY_DELAYS_SECONDS; when none is left, the order goes to operations
 * instead. The count is stored on the order and starts again only when a rider accepts or an
 * operator queues the order. Returns true when dispatch gave up.
 */
async function scheduleRetry(
  tx: Prisma.TransactionClient,
  options: DispatchInput & {
    order: LockedOrder;
    /** A fixed delay for an attempt that does not count. */
    uncountedDelayMs?: number;
  },
): Promise<boolean> {
  const { env, order, orderId } = options;
  const retry = order.dispatch_attempt_count + 1;
  const delayMs =
    options.uncountedDelayMs ?? dispatchRetryDelayMs(retry, env.DISPATCH_RETRY_DELAYS_SECONDS);
  if (delayMs === null) {
    await markForAttention(tx, orderId, 'DISPATCH_EXHAUSTED', {
      data: { dispatchStatus: 'EXHAUSTED', nextDispatchAt: null },
      details: { retries: order.dispatch_attempt_count, dispatch_round: order.dispatch_round },
    });
    return true;
  }

  const availableAt = new Date(Date.now() + delayMs);
  await tx.order.updateMany({
    where: { id: orderId },
    data: {
      dispatchStatus: 'WAITING_FOR_RIDER',
      nextDispatchAt: availableAt,
      dispatchAttemptCount: options.uncountedDelayMs === undefined ? retry : undefined,
    },
  });
  if (order.dispatch_status !== 'WAITING_FOR_RIDER') {
    // Tracking orders updates by event number, so every change that customers see needs one.
    await insertOrderEvent(tx, { orderId, eventType: 'dispatch.waiting_for_rider', payload: {} });
  }
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: 'dispatch.requested',
    payload: { order_id: orderId },
    availableAt,
  });
  return false;
}

/**
 * Tries again later because this attempt could not run. An unexpected failure counts as an attempt,
 * so an order that keeps failing ends with an operator. A Redis outage does not count.
 */
export async function deferDispatch(
  options: DispatchInput & { redis: Redis; countAttempt: boolean },
): Promise<void> {
  const gaveUp = await withTransactionRetry('dispatch.defer', () =>
    options.prisma.$transaction(async (tx) => {
      const order = await lockOrderForDispatch(tx, options);
      if (
        !order ||
        (
          await readReservationBlockers(tx, {
            ...options,
            round: order.dispatch_round,
            riders: [],
          })
        ).hasActiveOffer
      ) {
        return false;
      }
      return await scheduleRetry(tx, {
        ...options,
        order,
        uncountedDelayMs: options.countAttempt ? undefined : OUTAGE_RETRY_MS,
      });
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
  notifyOrderChanged(options.redis, options.orderId);
  if (gaveUp) {
    alertOperations(options.orderId, 'DISPATCH_EXHAUSTED');
  }
}

export async function handleDispatchRequested(
  options: DispatchInput & { redis: Redis },
): Promise<void> {
  const { prisma, env, orderId } = options;
  const [order] = await prisma.$queryRaw<
    Array<OrderState & { lat: number; lng: number; handled: boolean }>
  >`
    SELECT o.status::text, o.payment_status::text, o.dispatch_status::text,
      o.assigned_rider_id, r.lat, r.lng,
      EXISTS (
        SELECT 1 FROM offers
        WHERE order_id = o.id AND status IN ('PENDING', 'ACCEPTED')
      ) OR EXISTS (
        SELECT 1 FROM consumer_inbox
        WHERE consumer_name = ${DISPATCH_CONSUMER_NAME} AND event_id = ${options.eventId ?? null}::uuid
      ) AS handled
    FROM orders o
    INNER JOIN restaurants r ON r.user_id = o.restaurant_id
    WHERE o.id = ${orderId}::uuid
  `;
  if (!order || !isDispatchable(order) || order.handled) {
    return;
  }

  let riders: NearbyRider[];
  let apiSilent: boolean;
  try {
    riders = await findNearbyFreshRiders({
      redis: options.redis,
      restaurantLat: order.lat,
      restaurantLng: order.lng,
      radiusKm: env.DISPATCH_RADIUS_KM,
      offlineSeconds: env.RIDER_OFFLINE_SECONDS,
    });
    apiSilent = await isApiSilent(options.redis);
  } catch (error: unknown) {
    getLogger().error({ err: error, order_id: orderId }, 'Dispatch Redis lookup failed; retrying');
    await deferDispatch({ ...options, countAttempt: false });
    return;
  }

  const gaveUp = await withTransactionRetry('dispatch.reserve', () =>
    prisma.$transaction(async (tx) => {
      const locked = await lockOrderForDispatch(tx, options);
      if (!locked) {
        return false;
      }

      const offerId = randomUUID();
      const reservation = { ...options, offerId, round: locked.dispatch_round, riders };
      let riderId = riders.length
        ? await reserveNearestRider(tx, { ...reservation, wait: false })
        : null;
      let hasFreeRider = false;
      if (!riderId) {
        const blockers = await readReservationBlockers(tx, reservation);
        if (blockers.hasActiveOffer) {
          return false;
        }
        hasFreeRider = blockers.hasFreeRider;
        if (hasFreeRider) {
          riderId = await reserveNearestRider(tx, { ...reservation, wait: true });
        }
      }

      if (!riderId) {
        return await scheduleRetry(tx, {
          ...options,
          order: locked,
          // Losing a race for the last slot says nothing about the next free rider.
          uncountedDelayMs: hasFreeRider
            ? CONTENTION_RETRY_MS
            : apiSilent
              ? OUTAGE_RETRY_MS
              : undefined,
        });
      }

      await tx.order.updateMany({
        where: { id: orderId },
        data: { dispatchStatus: 'QUEUED', nextDispatchAt: null },
      });
      await insertOrderEvent(tx, {
        orderId,
        eventType: 'dispatch.offer_created',
        payload: { offer_id: offerId, rider_id: riderId },
      });
      await insertOutboxEvent(tx, {
        aggregateId: orderId,
        eventType: 'dispatch.offer_created',
        payload: { order_id: orderId, offer_id: offerId, rider_id: riderId },
      });
      return false;
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
  notifyOrderChanged(options.redis, orderId);
  if (gaveUp) {
    alertOperations(orderId, 'DISPATCH_EXHAUSTED');
  }
}
