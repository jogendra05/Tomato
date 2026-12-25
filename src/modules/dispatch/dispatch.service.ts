import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { getLogger } from '../../shared/observability/logger.js';
import { nextDispatchDelayMs } from './backoff.js';
import { findNearbyFreshRiders } from './candidates.js';

async function scheduleDispatchRetry(
  prisma: PrismaClient,
  options: {
    orderId: string;
    delayMs: number;
    dispatchStatus: 'QUEUED' | 'WAITING_FOR_RIDER';
    incrementRound: boolean;
  },
): Promise<void> {
  const availableAt = new Date(Date.now() + options.delayMs);
  await prisma.$transaction(async (tx) => {
    await tx.$queryRaw`SELECT id FROM orders WHERE id = ${options.orderId}::uuid FOR UPDATE`;
    const order = await tx.order.findUnique({ where: { id: options.orderId } });
    if (!order || order.status !== 'READY' || order.assignedRiderId) {
      return;
    }
    const active = await tx.offer.findFirst({
      where: { orderId: options.orderId, status: { in: ['PENDING', 'ACCEPTED'] } },
      select: { id: true },
    });
    if (active) {
      return;
    }

    await tx.order.update({
      where: { id: options.orderId },
      data: {
        dispatchStatus: options.dispatchStatus,
        nextDispatchAt: availableAt,
        dispatchAttemptCount: options.incrementRound ? 0 : order.dispatchAttemptCount + 1,
        dispatchRound: options.incrementRound ? order.dispatchRound + 1 : order.dispatchRound,
      },
    });
    await insertOutboxEvent(tx, {
      aggregateId: options.orderId,
      eventType: 'dispatch.requested',
      payload: { order_id: options.orderId },
      availableAt,
    });
  });
}

export async function handleDispatchRequested(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  orderId: string;
}): Promise<void> {
  const order = await options.prisma.order.findUnique({
    where: { id: options.orderId },
    include: { restaurant: true },
  });
  if (
    !order ||
    order.status !== 'READY' ||
    order.paymentStatus !== 'SUCCEEDED' ||
    order.assignedRiderId
  ) {
    return;
  }

  const existing = await options.prisma.offer.findFirst({
    where: { orderId: order.id, status: { in: ['PENDING', 'ACCEPTED'] } },
    select: { id: true },
  });
  if (existing) {
    return;
  }

  let candidates;
  try {
    candidates = await findNearbyFreshRiders({
      redis: options.redis,
      prisma: options.prisma,
      orderId: order.id,
      restaurantLat: order.restaurant.lat,
      restaurantLng: order.restaurant.lng,
      radiusKm: options.env.DISPATCH_RADIUS_KM,
      offlineSeconds: options.env.RIDER_OFFLINE_SECONDS,
      cooldownSeconds: options.env.DISPATCH_RIDER_COOLDOWN_SECONDS,
    });
  } catch (error: unknown) {
    getLogger().error({ err: error, order_id: order.id }, 'Dispatch Redis lookup failed');
    await scheduleDispatchRetry(options.prisma, {
      orderId: order.id,
      delayMs: nextDispatchDelayMs(
        order.dispatchAttemptCount + 1,
        options.env.DISPATCH_RETRY_BASE_SECONDS,
        options.env.DISPATCH_RETRY_MAX_SECONDS,
      ),
      dispatchStatus: 'WAITING_FOR_RIDER',
      incrementRound: false,
    });
    return;
  }

  const assigned = await options.prisma.$transaction(async (tx) => {
    await tx.$queryRaw`SELECT id FROM orders WHERE id = ${order.id}::uuid FOR UPDATE`;
    const locked = await tx.order.findUniqueOrThrow({ where: { id: order.id } });
    if (
      locked.status !== 'READY' ||
      locked.paymentStatus !== 'SUCCEEDED' ||
      locked.assignedRiderId
    ) {
      return false;
    }
    const active = await tx.offer.findFirst({
      where: { orderId: locked.id, status: { in: ['PENDING', 'ACCEPTED'] } },
      select: { id: true },
    });
    if (active) {
      return false;
    }

    for (const candidate of candidates) {
      await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${candidate.riderId}::uuid FOR UPDATE`;
      const reserved = await tx.$queryRaw<Array<{ user_id: string }>>`
        UPDATE riders
        SET active_load = active_load + 1
        WHERE user_id = ${candidate.riderId}::uuid
          AND is_active = TRUE
          AND active_load < capacity
          AND EXISTS (SELECT 1 FROM users WHERE users.id = riders.user_id AND users.is_active)
        RETURNING user_id
      `;
      if (reserved.length === 0) {
        continue;
      }

      const expiryRows = await tx.$queryRaw<Array<{ expires_at: Date }>>`
        SELECT NOW() + (${options.env.OFFER_TTL_SECONDS} * INTERVAL '1 second') AS expires_at
      `;
      const expiresAt = expiryRows[0]?.expires_at;
      if (!expiresAt) {
        throw new Error('Failed to compute offer expiry from the database clock');
      }
      const offer = await tx.offer.create({
        data: {
          orderId: locked.id,
          riderId: candidate.riderId,
          dispatchRound: locked.dispatchRound,
          status: 'PENDING',
          expiresAt,
        },
      });
      await tx.order.update({
        where: { id: locked.id },
        data: {
          dispatchStatus: 'QUEUED',
          nextDispatchAt: null,
        },
      });
      await insertOrderEvent(tx, {
        orderId: locked.id,
        eventType: 'dispatch.offer_created',
        payload: { offer_id: offer.id, rider_id: candidate.riderId },
      });
      await insertOutboxEvent(tx, {
        aggregateId: locked.id,
        eventType: 'dispatch.offer_created',
        payload: { order_id: locked.id, offer_id: offer.id, rider_id: candidate.riderId },
      });
      return true;
    }

    return false;
  });

  if (assigned) {
    return;
  }

  const latest = await options.prisma.order.findUnique({ where: { id: order.id } });
  if (!latest || latest.status !== 'READY' || latest.assignedRiderId) {
    return;
  }
  const stillActive = await options.prisma.offer.findFirst({
    where: { orderId: order.id, status: { in: ['PENDING', 'ACCEPTED'] } },
    select: { id: true },
  });
  if (stillActive) {
    return;
  }

  const nextAttempt = latest.dispatchAttemptCount + 1;
  const exhaust = nextAttempt >= options.env.DISPATCH_MAX_RAPID_ATTEMPTS;
  await scheduleDispatchRetry(options.prisma, {
    orderId: order.id,
    delayMs: exhaust
      ? options.env.DISPATCH_RIDER_COOLDOWN_SECONDS * 1000
      : nextDispatchDelayMs(
          nextAttempt,
          options.env.DISPATCH_RETRY_BASE_SECONDS,
          options.env.DISPATCH_RETRY_MAX_SECONDS,
        ),
    dispatchStatus: 'WAITING_FOR_RIDER',
    incrementRound: exhaust,
  });
}
