import type { Prisma, PrismaClient } from '@prisma/client';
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
import { lockOfferGroup, UNCONFIRMED } from './offer-group.js';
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
  /** Local time at which the answer is due, derived from the database clock. */
  dueAtMs: number;
  batchId: string | null;
  /** Accepted through the other offer of its batch and not answered yet, so it can still expire. */
  unconfirmed: boolean;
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
        batch_id: string | null;
        unconfirmed: boolean;
      }>
    >`
      SELECT o.id, o.order_id, o.rider_id, o.status::text AS status,
        (EXTRACT(EPOCH FROM o.expires_at - clock_timestamp()) * 1000)::float8 AS due_in_ms,
        o.batch_id,
        ${UNCONFIRMED} AS unconfirmed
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
        batchId: row.batch_id,
        unconfirmed: row.unconfirmed,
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
    ((offer.status === 'PENDING' || offer.unconfirmed) && offer.dueAtMs <= Date.now()) ||
    (presence !== null && isRiderOffline(presence, offer.riderId, env.RIDER_OFFLINE_SECONDS))
  );
}

/**
 * Ends an offer and asks for the next rider, in one transaction. Judges every offer of a batch, so
 * a timeout or an offline rider ends all that it applies to, or none. Rechecks everything under the
 * Order → Rider → Offer locks, because the rider may have accepted or picked up meanwhile. Returns
 * the orders that changed.
 */
async function clearOffer(
  prisma: PrismaClient,
  target: ActiveOffer,
  rider: { offline: boolean; lastSeenMs: number | null },
): Promise<string[]> {
  return await prisma.$transaction(async (tx) => {
    const offers = await lockOfferGroup(tx, target.id, target.riderId);
    const ending = offers.filter(
      (member) =>
        (member.status === 'PENDING' && (member.due || rider.offline)) ||
        (member.status === 'ACCEPTED' &&
          (rider.offline || (member.unconfirmed && member.due)) &&
          member.orderStatus === 'READY' &&
          member.assignedRiderId === member.riderId),
    );
    for (const member of ending) {
      const pending = member.status === 'PENDING';
      await releaseOfferReservation(tx, member, pending ? 'EXPIRED' : 'CANCELLED');
      if (member.orderStatus !== 'READY' || (pending && member.assignedRiderId)) {
        continue;
      }
      const eventType = pending ? 'dispatch.offer_expired' : 'dispatch.assignment_cleared';
      const details = {
        offer_id: member.id,
        rider_id: member.riderId,
        reason: endReason(pending && member.due, rider.offline),
        rider_last_seen_at: rider.lastSeenMs ? new Date(rider.lastSeenMs).toISOString() : null,
      };
      await requeueOrder(tx, member, eventType, details);
    }
    return ending.map((member) => member.orderId);
  }, DISPATCH_TRANSACTION_OPTIONS);
}

function endReason(timedOut: boolean, riderOffline: boolean): string {
  if (timedOut) {
    return 'OFFER_TIMEOUT';
  }
  return riderOffline ? 'RIDER_OFFLINE' : 'BATCH_NOT_CONFIRMED';
}

/** Takes the rider off the order and asks for the next one. */
async function requeueOrder(
  tx: Prisma.TransactionClient,
  offer: { id: string; orderId: string },
  eventType: string,
  details: Record<string, unknown>,
): Promise<void> {
  const { orderId } = offer;
  // Keeps the trace of the request that led to the offer.
  const [created] = await tx.$queryRaw<Array<{ correlation_id: string | null }>>`
    SELECT e.payload->>'correlation_id' AS correlation_id FROM outbox_events e
    WHERE e.aggregate_id = ${orderId}::uuid
      AND e.event_type = 'dispatch.offer_created'
      AND e.payload->'payload'->>'offer_id' = ${offer.id}
    LIMIT 1
  `;
  const correlationId = created?.correlation_id ?? undefined;
  await tx.order.updateMany({
    where: { id: orderId },
    data: { assignedRiderId: null, dispatchStatus: 'QUEUED', nextDispatchAt: null },
  });
  await insertOrderEvent(tx, { orderId, eventType, payload: details });
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType,
    payload: { order_id: orderId, ...details },
    correlationId,
  });
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: 'dispatch.requested',
    payload: { order_id: orderId },
    correlationId,
  });
  getLogger().info({ order_id: orderId, ...details }, `Dispatch: ${eventType}`);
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
  const endingBatches = new Set<string>();
  for (const offer of offers) {
    if (!needsClearing(offer, presence, options.env)) {
      active.push(offer);
      continue;
    }
    // The offers of a batch are judged in one transaction, so one of them is enough.
    if (offer.batchId) {
      if (endingBatches.has(offer.batchId)) {
        continue;
      }
      endingBatches.add(offer.batchId);
    }
    queue.push(offer);
  }

  let cleared = 0;
  let failed = 0;
  const clearNext = async (): Promise<void> => {
    for (let offer = queue.shift(); offer; offer = queue.shift()) {
      const current = offer;
      try {
        // Read again, because the rider may have pinged while other offers were being cleared.
        const latest = await tryObserveRiders(options.redis, [current.riderId]);
        const orderIds = await withTransactionRetry('dispatch.clear_offer', () =>
          clearOffer(options.prisma, current, {
            offline:
              latest !== null &&
              isRiderOffline(latest, current.riderId, options.env.RIDER_OFFLINE_SECONDS),
            lastSeenMs: latest?.lastSeenMs.get(current.riderId) ?? null,
          }),
        );
        cleared += 1;
        orderIds.forEach((orderId) => {
          notifyOrderChanged(options.redis, orderId);
        });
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
