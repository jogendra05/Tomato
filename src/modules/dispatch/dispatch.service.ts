import { randomUUID } from 'node:crypto';
import { Prisma, type PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import type { Env } from '../../config/env.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { getLogger } from '../../shared/observability/logger.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { nextDispatchDelayMs } from './backoff.js';
import { findNearbyFreshRiders } from './candidates.js';

export const DISPATCH_CONSUMER_NAME = 'tomato-dispatch';

const CONTENTION_RETRY_MS = 1000;
/** Backoff step used when Redis was down. Such a retry is not counted, so the delay is fixed. */
const REDIS_OUTAGE_BACKOFF_STEP = 2;

type OrderState = {
  status: string;
  payment_status: string;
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
    SELECT status::text, payment_status::text, assigned_rider_id,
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

/**
 * Reserves one slot on the nearest free rider and creates the offer, in one statement, so the
 * number of full riders nearby does not matter and at most one rider row is locked. The caller
 * holds the order lock.
 */
async function reserveNearestRider(
  tx: Prisma.TransactionClient,
  options: DispatchInput & { offerId: string; round: number; riderIds: string[]; wait: boolean },
): Promise<string | null> {
  // First pass over riders another transaction is changing right now. If only those are left, the
  // second call waits for the nearest one, whose free slot the UPDATE then checks again.
  const lock = options.wait ? Prisma.empty : Prisma.sql`FOR UPDATE OF r SKIP LOCKED`;
  const rows = await tx.$queryRaw<Array<{ rider_id: string }>>`
    WITH nearest AS (
      SELECT r.user_id
      FROM unnest(${options.riderIds}::uuid[]) WITH ORDINALITY AS candidate(rider_id, position)
      INNER JOIN riders r ON r.user_id = candidate.rider_id
      INNER JOIN users u ON u.id = r.user_id
      WHERE r.is_active
        AND u.is_active
        AND r.active_load < r.capacity
        AND NOT EXISTS (
          SELECT 1 FROM offers active
          WHERE active.order_id = ${options.orderId}::uuid
            AND active.status IN ('PENDING', 'ACCEPTED')
        )
        AND NOT EXISTS (
          SELECT 1 FROM offers recent
          WHERE recent.order_id = ${options.orderId}::uuid
            AND recent.rider_id = r.user_id
            AND recent.created_at >
              clock_timestamp() - (${options.env.DISPATCH_RIDER_COOLDOWN_SECONDS} * INTERVAL '1 second')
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
    INSERT INTO offers (id, order_id, rider_id, dispatch_round, status, created_at, expires_at)
    SELECT ${options.offerId}::uuid, ${options.orderId}::uuid, reserved.user_id, ${options.round},
      'PENDING', clock.now, clock.now + (${options.env.OFFER_TTL_SECONDS} * INTERVAL '1 second')
    FROM reserved, (SELECT clock_timestamp() AS now) AS clock
    RETURNING rider_id
  `;
  return rows[0]?.rider_id ?? null;
}

/** Tells apart "nobody is free", "someone took the slot first" and "already offered". */
async function readReservationBlockers(
  tx: Prisma.TransactionClient,
  options: DispatchInput & { riderIds: string[] },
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
        WHERE r.user_id = ANY(${options.riderIds}::uuid[])
          AND r.is_active AND u.is_active AND r.active_load < r.capacity
          AND NOT EXISTS (
            SELECT 1 FROM offers recent
            WHERE recent.order_id = ${options.orderId}::uuid
              AND recent.rider_id = r.user_id
              AND recent.created_at >
                clock_timestamp() - (${options.env.DISPATCH_RIDER_COOLDOWN_SECONDS} * INTERVAL '1 second')
          )
      ) AS has_free_rider
  `;
  return {
    hasActiveOffer: rows[0]?.has_active_offer ?? false,
    hasFreeRider: rows[0]?.has_free_rider ?? false,
  };
}

/** Stores the next attempt as a delayed outbox event, so it survives any crash. */
async function scheduleRetry(
  tx: Prisma.TransactionClient,
  options: DispatchInput & { order: LockedOrder; delayMs: number; countAttempt: boolean },
): Promise<void> {
  const { env, order } = options;
  const attempt = order.dispatch_attempt_count + (options.countAttempt ? 1 : 0);
  const exhausted = options.countAttempt && attempt >= env.DISPATCH_MAX_RAPID_ATTEMPTS;
  const delayMs = exhausted ? env.DISPATCH_RIDER_COOLDOWN_SECONDS * 1000 : options.delayMs;
  const availableAt = new Date(Date.now() + delayMs);

  await tx.order.updateMany({
    where: { id: options.orderId },
    data: {
      dispatchStatus: 'WAITING_FOR_RIDER',
      nextDispatchAt: availableAt,
      dispatchAttemptCount: exhausted ? 0 : attempt,
      dispatchRound: order.dispatch_round + (exhausted ? 1 : 0),
    },
  });
  await insertOutboxEvent(tx, {
    aggregateId: options.orderId,
    eventType: 'dispatch.requested',
    payload: { order_id: options.orderId },
    availableAt,
  });
}

/**
 * Tries again later because this attempt could not run. An unexpected failure counts as an attempt,
 * so an order that keeps failing backs off. A Redis outage does not: no rider search took place.
 */
export async function deferDispatch(
  options: DispatchInput & { countAttempt: boolean },
): Promise<void> {
  await withTransactionRetry('dispatch.defer', () =>
    options.prisma.$transaction(async (tx) => {
      const order = await lockOrderForDispatch(tx, options);
      if (
        !order ||
        (await readReservationBlockers(tx, { ...options, riderIds: [] })).hasActiveOffer
      ) {
        return;
      }
      await scheduleRetry(tx, {
        ...options,
        order,
        delayMs: nextDispatchDelayMs(
          options.countAttempt ? order.dispatch_attempt_count + 1 : REDIS_OUTAGE_BACKOFF_STEP,
          options.env.DISPATCH_RETRY_BASE_SECONDS,
          options.env.DISPATCH_RETRY_MAX_SECONDS,
        ),
      });
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
}

export async function handleDispatchRequested(
  options: DispatchInput & { redis: Redis },
): Promise<void> {
  const { prisma, env, orderId } = options;
  const [order] = await prisma.$queryRaw<
    Array<OrderState & { lat: number; lng: number; handled: boolean }>
  >`
    SELECT o.status::text, o.payment_status::text, o.assigned_rider_id, r.lat, r.lng,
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

  let riderIds: string[];
  try {
    riderIds = await findNearbyFreshRiders({
      redis: options.redis,
      restaurantLat: order.lat,
      restaurantLng: order.lng,
      radiusKm: env.DISPATCH_RADIUS_KM,
      offlineSeconds: env.RIDER_OFFLINE_SECONDS,
    });
  } catch (error: unknown) {
    getLogger().error({ err: error, order_id: orderId }, 'Dispatch Redis lookup failed; retrying');
    await deferDispatch({ ...options, countAttempt: false });
    return;
  }

  await withTransactionRetry('dispatch.reserve', () =>
    prisma.$transaction(async (tx) => {
      const locked = await lockOrderForDispatch(tx, options);
      if (!locked) {
        return;
      }

      const offerId = randomUUID();
      const reservation = { ...options, offerId, round: locked.dispatch_round, riderIds };
      let riderId = riderIds.length
        ? await reserveNearestRider(tx, { ...reservation, wait: false })
        : null;
      let hasFreeRider = false;
      if (!riderId) {
        const blockers = await readReservationBlockers(tx, { ...options, riderIds });
        if (blockers.hasActiveOffer) {
          return;
        }
        hasFreeRider = blockers.hasFreeRider;
        if (hasFreeRider) {
          riderId = await reserveNearestRider(tx, { ...reservation, wait: true });
        }
      }

      if (!riderId) {
        await scheduleRetry(tx, {
          ...options,
          order: locked,
          // Losing a race for the last slot says nothing about the next free rider.
          countAttempt: !hasFreeRider,
          delayMs: hasFreeRider
            ? CONTENTION_RETRY_MS
            : nextDispatchDelayMs(
                locked.dispatch_attempt_count + 1,
                env.DISPATCH_RETRY_BASE_SECONDS,
                env.DISPATCH_RETRY_MAX_SECONDS,
              ),
        });
        return;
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
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
}
