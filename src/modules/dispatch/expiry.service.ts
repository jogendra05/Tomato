import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { readRiderLastSeenMs } from '../../infrastructure/redis/location-update.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { insertOutboxEvent } from '../orders/outbox.js';
import { getLogger } from '../../shared/observability/logger.js';
import { releaseOfferReservation } from './release.js';

async function riderIsOffline(
  redis: Redis,
  riderId: string,
  offlineSeconds: number,
): Promise<boolean> {
  try {
    const lastSeenMs = await readRiderLastSeenMs(redis, riderId);
    if (lastSeenMs === null) {
      return true;
    }
    return !isRiderLocationFresh(lastSeenMs, Date.now(), offlineSeconds);
  } catch (error: unknown) {
    getLogger().error({ err: error, rider_id: riderId }, 'Offer expiry freshness lookup failed');
    return false;
  }
}

async function expirePendingOffer(
  prisma: PrismaClient,
  redis: Redis,
  env: Env,
  offerId: string,
  orderId: string,
  riderId: string,
): Promise<void> {
  const offline = await riderIsOffline(redis, riderId, env.RIDER_OFFLINE_SECONDS);
  await prisma.$transaction(async (tx) => {
    await tx.$queryRaw`SELECT id FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`;
    await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
    await tx.$queryRaw`SELECT id FROM offers WHERE id = ${offerId}::uuid FOR UPDATE`;

    const offer = await tx.offer.findUnique({ where: { id: offerId } });
    const order = await tx.order.findUnique({ where: { id: orderId } });
    if (!offer || !order || offer.status !== 'PENDING') {
      return;
    }
    const due = await tx.$queryRaw<Array<{ due: boolean }>>`
      SELECT expires_at <= NOW() AS due FROM offers WHERE id = ${offerId}::uuid
    `;
    if (!due[0]?.due && !offline) {
      return;
    }

    await releaseOfferReservation(tx, offer, 'EXPIRED');
    if (order.status === 'READY' && !order.assignedRiderId) {
      await tx.order.update({
        where: { id: order.id },
        data: { dispatchStatus: 'QUEUED', nextDispatchAt: null },
      });
      await insertOutboxEvent(tx, {
        aggregateId: order.id,
        eventType: 'dispatch.requested',
        payload: { order_id: order.id },
      });
      await insertOutboxEvent(tx, {
        aggregateId: order.id,
        eventType: 'dispatch.offer_expired',
        payload: { order_id: order.id, offer_id: offer.id, rider_id: riderId },
      });
    }
  });
}

async function reassignOfflineAcceptedOffer(
  prisma: PrismaClient,
  redis: Redis,
  env: Env,
  offerId: string,
  orderId: string,
  riderId: string,
): Promise<void> {
  const offline = await riderIsOffline(redis, riderId, env.RIDER_OFFLINE_SECONDS);
  if (!offline) {
    return;
  }
  await prisma.$transaction(async (tx) => {
    await tx.$queryRaw`SELECT id FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`;
    await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
    await tx.$queryRaw`SELECT id FROM offers WHERE id = ${offerId}::uuid FOR UPDATE`;

    const offer = await tx.offer.findUnique({ where: { id: offerId } });
    const order = await tx.order.findUnique({ where: { id: orderId } });
    if (!offer || !order || offer.status !== 'ACCEPTED' || order.status !== 'READY') {
      return;
    }
    if (order.assignedRiderId !== riderId) {
      return;
    }

    await releaseOfferReservation(tx, offer, 'CANCELLED');
    await tx.order.update({
      where: { id: order.id },
      data: {
        assignedRiderId: null,
        dispatchStatus: 'QUEUED',
        nextDispatchAt: null,
      },
    });
    await insertOutboxEvent(tx, {
      aggregateId: order.id,
      eventType: 'dispatch.requested',
      payload: { order_id: order.id },
    });
  });
}

export async function expireDueOffers(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
}): Promise<void> {
  const timedOut = await options.prisma.$queryRaw<
    Array<{ id: string; order_id: string; rider_id: string; expires_at: Date }>
  >`
    SELECT id, order_id, rider_id, expires_at
    FROM offers
    WHERE status = 'PENDING'
      AND expires_at <= NOW()
    ORDER BY expires_at ASC
    LIMIT 25
  `;

  for (const offer of timedOut) {
    await expirePendingOffer(
      options.prisma,
      options.redis,
      options.env,
      offer.id,
      offer.order_id,
      offer.rider_id,
    );
  }

  const pending = await options.prisma.$queryRaw<
    Array<{ id: string; order_id: string; rider_id: string; expires_at: Date }>
  >`
    SELECT id, order_id, rider_id, expires_at
    FROM offers
    WHERE status = 'PENDING'
      AND expires_at > NOW()
    ORDER BY expires_at ASC
    LIMIT 100
  `;

  for (const offer of pending) {
    const offline = await riderIsOffline(
      options.redis,
      offer.rider_id,
      options.env.RIDER_OFFLINE_SECONDS,
    );
    if (!offline) {
      continue;
    }
    await expirePendingOffer(
      options.prisma,
      options.redis,
      options.env,
      offer.id,
      offer.order_id,
      offer.rider_id,
    );
  }

  const accepted = await options.prisma.$queryRaw<
    Array<{ id: string; order_id: string; rider_id: string }>
  >`
    SELECT o.id, o.order_id, o.rider_id
    FROM offers o
    INNER JOIN orders ord ON ord.id = o.order_id
    WHERE o.status = 'ACCEPTED'
      AND ord.status = 'READY'
    LIMIT 100
  `;

  for (const offer of accepted) {
    const offline = await riderIsOffline(
      options.redis,
      offer.rider_id,
      options.env.RIDER_OFFLINE_SECONDS,
    );
    if (!offline) {
      continue;
    }
    await reassignOfflineAcceptedOffer(
      options.prisma,
      options.redis,
      options.env,
      offer.id,
      offer.order_id,
      offer.rider_id,
    );
  }
}
