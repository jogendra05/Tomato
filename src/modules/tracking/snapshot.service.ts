import type { OrderStatus, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import type { OrderDto } from '../orders/order.dto.js';
import { computeEta, type EtaConfig, type EtaResult } from './eta.js';
import { readRiderLocation, type RiderLocationSnapshot } from './location-read.js';
import { isTrackingOver, readTrackedOrders, type TrackedOrder } from './order-state.js';

export type TrackingSnapshot = {
  order_id: string;
  status: OrderStatus;
  dispatch_status: string;
  assigned_rider_id: string | null;
  rider_location: { lat: number; lng: number; received_at: string } | null;
  location_fresh: boolean;
  last_seen_age_seconds: number | null;
  eta_minutes: number | null;
  estimated_delivery_at: string | null;
};

export function etaConfigFromEnv(env: Env): EtaConfig {
  return {
    avgSpeedKmph: env.ETA_AVG_SPEED_KMPH,
    roadFactor: env.ETA_ROAD_FACTOR,
    pickupBufferMinutes: env.ETA_PICKUP_BUFFER_MINUTES,
  };
}

export function canTrackOrder(actor: AuthPrincipal, order: TrackedOrder): boolean {
  return (
    actor.role === 'ADMIN' ||
    (actor.role === 'CUSTOMER' && actor.userId === order.customerId) ||
    (actor.role === 'RESTAURANT' && actor.userId === order.restaurantId) ||
    (actor.role === 'RIDER' && actor.userId === order.assignedRiderId)
  );
}

/** ETA of a tracked order from the last known location of its rider. */
export function etaForOrder(
  order: TrackedOrder,
  location: { lat: number; lng: number; lastSeenMs: number } | null,
  env: Env,
  nowMs: number,
): EtaResult {
  return computeEta({
    status: order.status,
    assignedRiderId: order.assignedRiderId,
    locationFresh:
      location !== null &&
      isRiderLocationFresh(location.lastSeenMs, nowMs, env.RIDER_OFFLINE_SECONDS),
    rider: location,
    restaurant: { lat: order.restaurantLat, lng: order.restaurantLng },
    customer: { lat: order.deliveryLat, lng: order.deliveryLng },
    config: etaConfigFromEnv(env),
    now: new Date(nowMs),
  });
}

export async function loadAuthorizedTrackingOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  orderId: string,
): Promise<TrackedOrder> {
  try {
    const [order] = await readTrackedOrders(prisma, [orderId]);
    if (!order) {
      throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
    }
    if (!canTrackOrder(actor, order)) {
      throw new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.');
    }
    return order;
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'tracking.authorize',
      unavailableMessage: 'Order tracking is temporarily unavailable.',
    });
  }
}

/** Checks access and reads the current state. A finished order never carries a rider location. */
export async function buildTrackingSnapshot(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
}): Promise<{
  order: TrackedOrder;
  location: RiderLocationSnapshot | null;
  snapshot: TrackingSnapshot;
}> {
  const order = await loadAuthorizedTrackingOrder(options.prisma, options.actor, options.orderId);

  try {
    const location =
      order.assignedRiderId && !isTrackingOver(order.status)
        ? await readRiderLocation(options.redis, order.assignedRiderId)
        : null;
    const nowMs = Date.now();
    const eta = etaForOrder(order, location, options.env, nowMs);

    return {
      order,
      location,
      snapshot: {
        order_id: order.id,
        status: order.status,
        dispatch_status: order.dispatchStatus,
        assigned_rider_id: order.assignedRiderId,
        rider_location: location && {
          lat: location.lat,
          lng: location.lng,
          received_at: new Date(location.receivedAtMs).toISOString(),
        },
        location_fresh:
          location !== null &&
          isRiderLocationFresh(location.lastSeenMs, nowMs, options.env.RIDER_OFFLINE_SECONDS),
        last_seen_age_seconds:
          location && Math.max(0, Math.floor((nowMs - location.lastSeenMs) / 1000)),
        eta_minutes: eta.etaMinutes,
        estimated_delivery_at: eta.estimatedDeliveryAt,
      },
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'tracking.snapshot',
      unavailableMessage: 'Order tracking is temporarily unavailable.',
    });
  }
}

export async function attachOrderEta(
  prisma: PrismaClient,
  redis: Redis,
  env: Env,
  order: OrderDto,
): Promise<OrderDto> {
  const withoutEta = { ...order, eta_minutes: null, estimated_delivery_at: null };
  if (!order.assigned_rider_id || isTrackingOver(order.status)) {
    return withoutEta;
  }
  try {
    const [[tracked], location] = await Promise.all([
      readTrackedOrders(prisma, [order.id]),
      readRiderLocation(redis, order.assigned_rider_id),
    ]);
    // The assignment can change between the two reads, and then the location is someone else's.
    if (!tracked || tracked.assignedRiderId !== order.assigned_rider_id) {
      return withoutEta;
    }
    const eta = etaForOrder(tracked, location, env, Date.now());
    return {
      ...order,
      eta_minutes: eta.etaMinutes,
      estimated_delivery_at: eta.estimatedDeliveryAt,
    };
  } catch {
    return withoutEta;
  }
}
