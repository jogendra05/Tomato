import { randomUUID } from 'node:crypto';
import type { Prisma, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { isApiSilent } from '../../infrastructure/redis/rider-presence.js';
import type { Env } from '../../config/env.js';
import { isDependencyUnavailable } from '../../shared/errors/map-error.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { getLogger } from '../../shared/observability/logger.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { alertOperations, markForAttention } from '../orders/attention.js';
import { notifyOrderChanged } from '../tracking/notify.js';
import { dispatchRetryDelayMs } from './backoff.js';
import { findNearbyFreshRiders, type NearbyRider } from './candidates.js';
import {
  lockPartnerOrder,
  readReservationBlockers,
  reserveFirstRider,
  type OrderToOffer,
} from './reservation.js';
import {
  BATCH_TRIED,
  planDispatch,
  zoneMarginKm,
  type BatchPlan,
  type DispatchPlan,
  type Ranking,
} from './selection.js';

export const DISPATCH_CONSUMER_NAME = 'tomato-dispatch';

const CONTENTION_RETRY_MS = 1000;
/** When the only free riders are kept for their own zone. Not counted. The next search takes them. */
const HELD_RETRY_MS = 5000;
/** Such a retry is not counted: without Redis or an API, no rider can be found. */
const OUTAGE_RETRY_MS = 10_000;
type OrderState = {
  status: string;
  payment_status: string;
  dispatch_status: string;
  assigned_rider_id: string | null;
};

type LockedOrder = OrderState & {
  dispatch_round: number;
  dispatch_attempt_count: number;
  next_dispatch_at: Date | null;
};

type DispatchInput = {
  prisma: PrismaClient;
  env: Env;
  orderId: string;
  /** Kafka event being handled. Recorded in the same transaction, so a replay changes nothing. */
  eventId?: string;
  /** `retry_at` of that event: the retry it stands for. Missing for an immediate request. */
  retryAt?: string;
  /** The retry was brought forward because a rider became free. It never uses up an attempt. */
  early?: boolean;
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
 * The order has moved on since this delayed retry was written, for example because it was offered as the
 * partner of another order. Whatever changed `next_dispatch_at` wrote an event of its own if the
 * order still needs one, so following this one too would start a second chain of retries.
 */
function isSuperseded(order: LockedOrder, options: DispatchInput): boolean {
  return (
    options.retryAt !== undefined &&
    order.next_dispatch_at?.getTime() !== Date.parse(options.retryAt)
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
      dispatch_round, dispatch_attempt_count, next_dispatch_at
    FROM orders
    WHERE id = ${options.orderId}::uuid
    FOR UPDATE
  `;
  const order = rows[0];
  if (!order || !isDispatchable(order) || isSuperseded(order, options)) {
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
 * Stores the next attempt as a delayed outbox event, so it survives any crash. A counted attempt
 * uses up one of DISPATCH_MAX_RETRIES; when none is left, the order goes to operations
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
  const now = Date.now();
  const planned = options.early && options.retryAt ? new Date(options.retryAt) : null;
  if (planned && planned.getTime() > now) {
    // An early retry that found nobody goes back to its planned time. If it only lost a race for a
    // free rider, it tries again before, still as an early one.
    const again = options.uncountedDelayMs === CONTENTION_RETRY_MS && now + CONTENTION_RETRY_MS;
    const early = again !== false && again < planned.getTime();
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'dispatch.requested',
      payload: { order_id: orderId, retry_at: options.retryAt, ...(early && { early }) },
      availableAt: early ? new Date(again) : planned,
    });
    return false;
  }

  const retry = order.dispatch_attempt_count + 1;
  const delayMs =
    options.uncountedDelayMs ??
    dispatchRetryDelayMs(retry, {
      seconds: env.DISPATCH_RETRY_SECONDS,
      maxRetries: env.DISPATCH_MAX_RETRIES,
    });
  if (delayMs === null) {
    await markForAttention(tx, orderId, 'DISPATCH_EXHAUSTED', {
      data: { dispatchStatus: 'EXHAUSTED', nextDispatchAt: null },
      details: { retries: order.dispatch_attempt_count, dispatch_round: order.dispatch_round },
    });
    return true;
  }

  const availableAt = new Date(now + delayMs);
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
    payload: { order_id: orderId, retry_at: availableAt.toISOString() },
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

type Reservation = {
  riderId: string;
  ranking: Ranking;
  /** In the order of pickup. */
  orders: Array<OrderToOffer & { correlationId?: string }>;
  batch: { id: string; plan: BatchPlan } | null;
};

/** Reserves one rider for this order and a partner, or does nothing. */
async function reserveBatch(
  tx: Prisma.TransactionClient,
  options: { env: Env; own: OrderToOffer; batches: BatchPlan[] },
): Promise<Reservation | null> {
  const partner = await lockPartnerOrder(
    tx,
    options.batches.map((plan) => plan.partnerId),
  );
  const plan = options.batches.find((candidate) => candidate.partnerId === partner?.id);
  if (!partner || !plan) {
    return null;
  }
  const members: Reservation['orders'] = [
    options.own,
    {
      orderId: partner.id,
      offerId: randomUUID(),
      round: partner.dispatch_round,
      extraPickupKm: 0,
      correlationId: partner.correlation_id ?? undefined,
    },
  ];
  const orders = plan.route.pickupOrder.map((index, position) => ({
    ...members[index]!,
    extraPickupKm: position === 0 ? 0 : plan.betweenPickupsKm,
  }));
  const id = randomUUID();
  const riderId = await reserveFirstRider(tx, {
    env: options.env,
    orders,
    batchId: id,
    riders: plan.riders,
    wait: false,
  });
  return riderId ? { riderId, ranking: plan, orders, batch: { id, plan } } : null;
}

const round = (value: number): number => Math.round(value * 1000) / 1000;

/** Why this rider was chosen. For logs and order events only; no API returns it. */
function explainSelection(
  { riderId, ranking, batch }: Reservation,
  plan: DispatchPlan,
): Record<string, unknown> {
  const rider = ranking.riders.find((candidate) => candidate.id === riderId);
  const { orderZone } = ranking;
  return {
    // To the first pickup, which in a batch can be the other order's.
    distance_km: round(rider?.distanceKm ?? 0),
    surge_penalty_km: round(rider?.surgePenaltyKm ?? 0),
    score_km: round(rider?.scoreKm ?? 0),
    rider_load: rider?.load ?? null,
    rider_capacity: rider?.capacity ?? null,
    rider_zone: {
      id: rider?.zone,
      waiting_orders: rider?.zoneOrders,
      free_slots: rider?.zoneFreeSlots,
      pressure: round(rider?.zonePressure ?? 0),
    },
    order_zone: {
      id: orderZone.zone,
      waiting_orders: orderZone.orders,
      free_slots: orderZone.freeSlots,
      pressure: round(orderZone.pressure),
    },
    candidates: ranking.riders.length,
    held_riders: plan.heldRiders,
    ...(batch && {
      batch: {
        id: batch.id,
        route_km: round(batch.plan.route.routeKm),
        saved_km: round(batch.plan.route.savedKm),
        detour_km: round(batch.plan.route.detourKm),
      },
    }),
  };
}

async function recordOffers(
  tx: Prisma.TransactionClient,
  reservation: Reservation,
  selection: Record<string, unknown>,
): Promise<void> {
  for (const [index, { orderId, offerId, correlationId }] of reservation.orders.entries()) {
    const offer = { offer_id: offerId, rider_id: reservation.riderId };
    await tx.order.updateMany({
      where: { id: orderId },
      data: { dispatchStatus: 'QUEUED', nextDispatchAt: null },
    });
    await insertOrderEvent(tx, {
      orderId,
      eventType: 'dispatch.offer_created',
      payload: {
        ...offer,
        selection: reservation.batch ? { ...selection, batch_position: index + 1 } : selection,
      },
    });
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'dispatch.offer_created',
      payload: { order_id: orderId, ...offer },
      correlationId,
    });
  }
}

export async function handleDispatchRequested(
  options: DispatchInput & { redis: Redis },
): Promise<void> {
  const { prisma, env, orderId } = options;
  const [order] = await prisma.$queryRaw<
    Array<
      OrderState & {
        dispatch_attempt_count: number;
        lat: number;
        lng: number;
        delivery_lat: number;
        delivery_lng: number;
        batch_tried: boolean;
        offered_before: boolean;
        handled: boolean;
      }
    >
  >`
    SELECT o.status::text, o.payment_status::text, o.dispatch_status::text,
      o.assigned_rider_id, o.dispatch_attempt_count, r.lat, r.lng, o.delivery_lat, o.delivery_lng,
      ${BATCH_TRIED} AS batch_tried,
      EXISTS (
        SELECT 1 FROM offers earlier
        WHERE earlier.order_id = o.id AND earlier.dispatch_round = o.dispatch_round
      ) AS offered_before,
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
      radiusKm: env.DISPATCH_RADIUS_KM + zoneMarginKm(env),
      offlineSeconds: env.RIDER_OFFLINE_SECONDS,
    });
    apiSilent = await isApiSilent(options.redis);
  } catch (error: unknown) {
    getLogger().error({ err: error, order_id: orderId }, 'Dispatch Redis lookup failed; retrying');
    await deferDispatch({ ...options, countAttempt: false });
    return;
  }

  // An order leaves riders to another zone on the first search of a round only. A search without a
  // result changes the status, and an offer that ended leaves its row, so neither starts this again.
  const firstSearch =
    order.dispatch_status === 'QUEUED' &&
    order.dispatch_attempt_count === 0 &&
    !order.offered_before;
  // Read before the transaction, so that a failure can fall back and no lock is held meanwhile.
  // The plan only sorts riders and partners. The reservation checks every rule again.
  const plan = await planDispatch({
    prisma,
    env,
    orderId,
    trip: {
      pickup: { lat: order.lat, lng: order.lng },
      delivery: { lat: order.delivery_lat, lng: order.delivery_lng },
    },
    riders,
    firstSearch,
    mayBatch: !order.batch_tried,
  });

  const reserve = async (
    batches: BatchPlan[],
  ): Promise<{
    gaveUp: boolean;
    made: Reservation | null;
    retrying?: boolean;
    selection?: Record<string, unknown>;
  }> =>
    await withTransactionRetry('dispatch.reserve', () =>
      prisma.$transaction(async (tx) => {
        const nothing = { gaveUp: false, made: null };
        const locked = await lockOrderForDispatch(tx, options);
        if (!locked) {
          return nothing;
        }
        const own = {
          orderId,
          offerId: randomUUID(),
          round: locked.dispatch_round,
          extraPickupKm: 0,
        };
        let made = batches.length ? await reserveBatch(tx, { env, own, batches }) : null;
        let hasFreeRider = false;
        if (!made) {
          const candidates = plan.single.riders;
          const alone = { env, orders: [own], batchId: null, riders: candidates };
          let riderId = candidates.length
            ? await reserveFirstRider(tx, { ...alone, wait: false })
            : null;
          if (!riderId) {
            const blockers = await readReservationBlockers(tx, { ...own, env, riders: candidates });
            if (blockers.hasActiveOffer) {
              return nothing;
            }
            hasFreeRider = blockers.hasFreeRider;
            if (hasFreeRider) {
              riderId = await reserveFirstRider(tx, { ...alone, wait: true });
            }
          }
          made = riderId ? { riderId, ranking: plan.single, orders: [own], batch: null } : null;
        }

        if (!made) {
          const gaveUp = await scheduleRetry(tx, {
            ...options,
            order: locked,
            // Losing a race for the last slot says nothing about the next free rider.
            uncountedDelayMs: hasFreeRider
              ? CONTENTION_RETRY_MS
              : apiSilent
                ? OUTAGE_RETRY_MS
                : plan.heldRiders > 0
                  ? HELD_RETRY_MS
                  : undefined,
          });
          return { gaveUp, made: null, retrying: !gaveUp };
        }
        const selection = explainSelection(made, plan);
        await recordOffers(tx, made, selection);
        if (options.early && locked.dispatch_attempt_count > 0) {
          // If this offer is declined, the search after it counts again and takes this place, so
          // riders who come online and decline cannot use up the planned retries.
          await tx.order.updateMany({
            where: { id: orderId },
            data: { dispatchAttemptCount: { decrement: 1 } },
          });
        }
        return { gaveUp: false, made, selection };
      }, DISPATCH_TRANSACTION_OPTIONS),
    );

  let result: Awaited<ReturnType<typeof reserve>>;
  try {
    result = await reserve(plan.batches);
  } catch (error: unknown) {
    if (plan.batches.length === 0 || isDependencyUnavailable(error)) {
      throw error;
    }
    // A problem with the partner must not cost this order an attempt.
    getLogger().error({ err: error, order_id: orderId }, 'Batch failed; offering the order alone');
    result = await reserve([]);
  }

  const { made } = result;
  if (made) {
    const orderIds = made.orders.map((member) => member.orderId);
    getLogger().info(
      { order_id: orderId, order_ids: orderIds, rider_id: made.riderId, ...result.selection },
      'Dispatch: rider selected',
    );
    orderIds.forEach((id) => {
      notifyOrderChanged(options.redis, id);
    });
    return;
  }
  if (result.retrying && plan.heldRiders > 0) {
    getLogger().info(
      { order_id: orderId, held_riders: plan.heldRiders },
      'Dispatch: no rider yet; nearby riders are kept for orders in their own zone',
    );
  }
  notifyOrderChanged(options.redis, orderId);
  if (result.gaveUp) {
    alertOperations(orderId, 'DISPATCH_EXHAUSTED');
  }
}
