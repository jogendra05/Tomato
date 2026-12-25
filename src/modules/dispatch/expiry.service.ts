import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import type { Env } from '../../config/env.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import {
  isRiderOffline,
  observeRiderPresence,
  type RiderPresence,
} from '../../infrastructure/redis/rider-presence.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { getLogger } from '../../shared/observability/logger.js';
import { notifyOrderChanged } from '../tracking/notify.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { releaseOfferReservation } from './release.js';

const PAGE_SIZE = 200;
/** Each clears one offer in its own transaction. Leaves a worker connection for other work. */
const CLEAR_CONCURRENCY = 2;

/** An offer that can still expire, or an accepted one whose rider has not picked up yet. */
export type ActiveOffer = {
  id: string;
  orderId: string;
  riderId: string;
  status: 'PENDING' | 'ACCEPTED';
  /** Local time at which a pending offer becomes due, derived from the database clock. */
  dueAtMs: number;
};

async function listActiveOffers(prisma: PrismaClient): Promise<ActiveOffer[]> {
  const offers: ActiveOffer[] = [];
  let cursor = '00000000-0000-0000-0000-000000000000';
  for (;;) {
    const page = await prisma.$queryRaw<
      Array<{
        id: string;
        order_id: string;
        rider_id: string;
        status: 'PENDING' | 'ACCEPTED';
        due_in_ms: number;
      }>
    >`
      SELECT o.id, o.order_id, o.rider_id, o.status::text AS status,
        (EXTRACT(EPOCH FROM o.expires_at - clock_timestamp()) * 1000)::float8 AS due_in_ms
      FROM offers o
      INNER JOIN orders ord ON ord.id = o.order_id
      WHERE o.id > ${cursor}::uuid
        AND (o.status = 'PENDING' OR (o.status = 'ACCEPTED' AND ord.status = 'READY'))
      ORDER BY o.id
      LIMIT ${PAGE_SIZE}
    `;
    const now = Date.now();
    offers.push(
      ...page.map((row) => ({
        id: row.id,
        orderId: row.order_id,
        riderId: row.rider_id,
        status: row.status,
        dueAtMs: now + row.due_in_ms,
      })),
    );
    const last = page.at(-1);
    if (!last || page.length < PAGE_SIZE) {
      return offers;
    }
    cursor = last.id;
  }
}

/** Null when Redis cannot answer. Offers still expire on time, but nobody is judged offline. */
export async function tryObserveRiders(
  redis: Redis,
  riderIds: readonly string[],
): Promise<RiderPresence | null> {
  try {
    await connectRedis(redis);
    return await observeRiderPresence(redis, riderIds);
  } catch (error: unknown) {
    getLogger().warn({ err: error }, 'Rider presence unavailable; offline checks are paused');
    return null;
  }
}

export function needsClearing(
  offer: ActiveOffer,
  presence: RiderPresence | null,
  env: Env,
): boolean {
  return (
    (offer.status === 'PENDING' && offer.dueAtMs <= Date.now()) ||
    (presence !== null && isRiderOffline(presence, offer.riderId, env.RIDER_OFFLINE_SECONDS))
  );
}

/**
 * Ends one offer and asks for the next rider, in one transaction. Rechecks everything under the
 * Order → Rider → Offer locks, because the rider may have accepted or picked up meanwhile.
 */
async function clearOffer(
  prisma: PrismaClient,
  offer: ActiveOffer,
  rider: { offline: boolean; lastSeenMs: number | null },
): Promise<void> {
  await prisma.$transaction(async (tx) => {
    const orders = await tx.$queryRaw<Array<{ status: string; assigned_rider_id: string | null }>>`
      SELECT status::text, assigned_rider_id FROM orders
      WHERE id = ${offer.orderId}::uuid FOR UPDATE
    `;
    await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${offer.riderId}::uuid FOR UPDATE`;
    const offers = await tx.$queryRaw<
      Array<{
        status: string;
        due: boolean;
        reservation_released_at: Date | null;
        correlation_id: string | null;
      }>
    >`
      SELECT o.status::text, o.expires_at <= clock_timestamp() AS due, o.reservation_released_at,
        (
          SELECT e.payload->>'correlation_id' FROM outbox_events e
          WHERE e.aggregate_id = o.order_id
            AND e.event_type = 'dispatch.offer_created'
            AND e.payload->'payload'->>'offer_id' = o.id::text
          LIMIT 1
        ) AS correlation_id
      FROM offers o
      WHERE o.id = ${offer.id}::uuid
      FOR UPDATE OF o
    `;
    const order = orders[0];
    const current = offers[0];
    if (!order || !current) {
      return;
    }

    const pending = current.status === 'PENDING' && (current.due || rider.offline);
    const abandoned =
      current.status === 'ACCEPTED' &&
      rider.offline &&
      order.status === 'READY' &&
      order.assigned_rider_id === offer.riderId;
    if (!pending && !abandoned) {
      return;
    }

    await releaseOfferReservation(
      tx,
      {
        id: offer.id,
        riderId: offer.riderId,
        reservationReleasedAt: current.reservation_released_at,
      },
      pending ? 'EXPIRED' : 'CANCELLED',
    );
    if (order.status !== 'READY' || (pending && order.assigned_rider_id)) {
      return;
    }

    const eventType = pending ? 'dispatch.offer_expired' : 'dispatch.assignment_cleared';
    const reason = pending && current.due ? 'OFFER_TIMEOUT' : 'RIDER_OFFLINE';
    const details = {
      offer_id: offer.id,
      rider_id: offer.riderId,
      reason,
      rider_last_seen_at: rider.lastSeenMs ? new Date(rider.lastSeenMs).toISOString() : null,
    };
    await tx.order.updateMany({
      where: { id: offer.orderId },
      data: { assignedRiderId: null, dispatchStatus: 'QUEUED', nextDispatchAt: null },
    });

    // Keeps the trace of the request that led to the offer.
    const correlationId = current.correlation_id ?? undefined;
    await insertOrderEvent(tx, { orderId: offer.orderId, eventType, payload: details });
    await insertOutboxEvent(tx, {
      aggregateId: offer.orderId,
      eventType,
      payload: { order_id: offer.orderId, ...details },
      correlationId,
    });
    await insertOutboxEvent(tx, {
      aggregateId: offer.orderId,
      eventType: 'dispatch.requested',
      payload: { order_id: offer.orderId },
      correlationId,
    });
    getLogger().info({ order_id: offer.orderId, ...details }, `Dispatch: ${eventType}`);
  }, DISPATCH_TRANSACTION_OPTIONS);
}

/**
 * Checks every active offer once. One failure does not stop the others. Returns the offers
 * that are still active, so the caller can watch them without asking PostgreSQL again.
 */
export async function expireDueOffers(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
}): Promise<{ active: ActiveOffer[]; cleared: number; failed: number }> {
  const offers = await listActiveOffers(options.prisma);
  const presence = await tryObserveRiders(options.redis, [
    ...new Set(offers.map((offer) => offer.riderId)),
  ]);

  const active: ActiveOffer[] = [];
  const queue: ActiveOffer[] = [];
  for (const offer of offers) {
    (needsClearing(offer, presence, options.env) ? queue : active).push(offer);
  }

  let cleared = 0;
  let failed = 0;
  const clearNext = async (): Promise<void> => {
    for (let offer = queue.shift(); offer; offer = queue.shift()) {
      const current = offer;
      try {
        // Read again, because the rider may have pinged while other offers were being cleared.
        const latest = await tryObserveRiders(options.redis, [current.riderId]);
        await withTransactionRetry('dispatch.clear_offer', () =>
          clearOffer(options.prisma, current, {
            offline:
              latest !== null &&
              isRiderOffline(latest, current.riderId, options.env.RIDER_OFFLINE_SECONDS),
            lastSeenMs: latest?.lastSeenMs.get(current.riderId) ?? null,
          }),
        );
        cleared += 1;
        notifyOrderChanged(options.redis, current.orderId);
      } catch (error: unknown) {
        failed += 1;
        getLogger().error(
          { err: error, offer_id: current.id, order_id: current.orderId },
          'Offer could not be cleared; will retry',
        );
      }
    }
  };
  await Promise.all(Array.from({ length: CLEAR_CONCURRENCY }, clearNext));
  return { active, cleared, failed };
}
