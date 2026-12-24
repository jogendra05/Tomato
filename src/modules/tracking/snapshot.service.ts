import type { OrderStatus, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import type { OrderDto } from '../orders/order.dto.js';
import { computeEta, type EtaConfig } from './eta.js';
import { readRiderLocation } from './location-read.js';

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

export type AuthorizedTrackingOrder = {
  id: string;
  status: OrderStatus;
  dispatchStatus: string;
  assignedRiderId: string | null;
  customerId: string;
  restaurantId: string;
  deliveryLat: number;
  deliveryLng: number;
  restaurantLat: number;
  restaurantLng: number;
};

export function etaConfigFromEnv(env: Env): EtaConfig {
  return {
    avgSpeedKmph: env.ETA_AVG_SPEED_KMPH,
    roadFactor: env.ETA_ROAD_FACTOR,
    pickupBufferMinutes: env.ETA_PICKUP_BUFFER_MINUTES,
  };
}

function canTrackOrder(actor: AuthPrincipal, order: AuthorizedTrackingOrder): boolean {
  return (
    actor.role === 'ADMIN' ||
    (actor.role === 'CUSTOMER' && actor.userId === order.customerId) ||
    (actor.role === 'RESTAURANT' && actor.userId === order.restaurantId) ||
    (actor.role === 'RIDER' && actor.userId === order.assignedRiderId)
  );
}

export async function loadAuthorizedTrackingOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  orderId: string,
): Promise<AuthorizedTrackingOrder> {
  try {
    const order = await prisma.order.findUnique({
      where: { id: orderId },
      include: { restaurant: { select: { lat: true, lng: true } } },
    });
    if (!order) {
      throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
    }

    const authorized: AuthorizedTrackingOrder = {
      id: order.id,
      status: order.status,
      dispatchStatus: order.dispatchStatus,
      assignedRiderId: order.assignedRiderId,
      customerId: order.customerId,
      restaurantId: order.restaurantId,
      deliveryLat: order.deliveryLat,
      deliveryLng: order.deliveryLng,
      restaurantLat: order.restaurant.lat,
      restaurantLng: order.restaurant.lng,
    };

    if (!canTrackOrder(actor, authorized)) {
      throw new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.');
    }

    return authorized;
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'tracking.authorize',
      unavailableMessage: 'Order tracking is temporarily unavailable.',
    });
  }
}

export async function buildTrackingSnapshot(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
  nowMs?: number;
}): Promise<{ order: AuthorizedTrackingOrder; snapshot: TrackingSnapshot }> {
  const order = await loadAuthorizedTrackingOrder(options.prisma, options.actor, options.orderId);
  const nowMs = options.nowMs ?? Date.now();

  try {
    let riderLocation: TrackingSnapshot['rider_location'] = null;
    let locationFresh = false;
    let lastSeenAgeSeconds: number | null = null;
    let riderCoords: { lat: number; lng: number } | null = null;

    if (order.assignedRiderId) {
      const location = await readRiderLocation(options.redis, order.assignedRiderId);
      if (location) {
        riderCoords = { lat: location.lat, lng: location.lng };
        riderLocation = {
          lat: location.lat,
          lng: location.lng,
          received_at: new Date(location.receivedAtMs).toISOString(),
        };
        lastSeenAgeSeconds = Math.max(0, Math.floor((nowMs - location.lastSeenMs) / 1000));
        locationFresh = isRiderLocationFresh(
          location.lastSeenMs,
          nowMs,
          options.env.RIDER_OFFLINE_SECONDS,
        );
      }
    }

    const eta = computeEta({
      status: order.status,
      assignedRiderId: order.assignedRiderId,
      locationFresh,
      rider: riderCoords,
      restaurant: { lat: order.restaurantLat, lng: order.restaurantLng },
      customer: { lat: order.deliveryLat, lng: order.deliveryLng },
      config: etaConfigFromEnv(options.env),
      now: new Date(nowMs),
    });

    return {
      order,
      snapshot: {
        order_id: order.id,
        status: order.status,
        dispatch_status: order.dispatchStatus,
        assigned_rider_id: order.assignedRiderId,
        rider_location: riderLocation,
        location_fresh: locationFresh,
        last_seen_age_seconds: lastSeenAgeSeconds,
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
  try {
    if (!order.assigned_rider_id) {
      return { ...order, eta_minutes: null, estimated_delivery_at: null };
    }

    const restaurant = await prisma.restaurant.findUnique({
      where: { userId: order.restaurant_id },
      select: { lat: true, lng: true },
    });
    const stored = await prisma.order.findUnique({
      where: { id: order.id },
      select: { deliveryLat: true, deliveryLng: true, status: true },
    });
    if (!restaurant || !stored) {
      return { ...order, eta_minutes: null, estimated_delivery_at: null };
    }

    const location = await readRiderLocation(redis, order.assigned_rider_id);
    const nowMs = Date.now();
    const locationFresh =
      location !== null &&
      isRiderLocationFresh(location.lastSeenMs, nowMs, env.RIDER_OFFLINE_SECONDS);
    const eta = computeEta({
      status: stored.status,
      assignedRiderId: order.assigned_rider_id,
      locationFresh,
      rider: location ? { lat: location.lat, lng: location.lng } : null,
      restaurant: { lat: restaurant.lat, lng: restaurant.lng },
      customer: { lat: stored.deliveryLat, lng: stored.deliveryLng },
      config: etaConfigFromEnv(env),
      now: new Date(nowMs),
    });

    return {
      ...order,
      eta_minutes: eta.etaMinutes,
      estimated_delivery_at: eta.estimatedDeliveryAt,
    };
  } catch {
    return { ...order, eta_minutes: null, estimated_delivery_at: null };
  }
}
