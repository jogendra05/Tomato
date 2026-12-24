import type { OrderStatus, PaymentStatus, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { AppError } from '../../shared/errors/app-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { computeEta, travelMinutes, haversineDistanceKm } from '../tracking/eta.js';
import { readRiderLocation } from '../tracking/location-read.js';
import { etaConfigFromEnv } from '../tracking/snapshot.service.js';
import { classifyOrderDelay, type DelayClassification } from './delay.js';

export const SUPPORT_TOOL_NAMES = [
  'get_order_snapshot',
  'get_order_timeline',
  'get_latest_rider_location',
  'classify_order_delay',
] as const;

export type SupportToolName = (typeof SUPPORT_TOOL_NAMES)[number];

export type SupportFacts = {
  status: string;
  payment_status: string;
  assigned_rider_id: string | null;
  rider_location: { lat: number; lng: number; received_at: string } | null;
  last_seen_age_seconds: number | null;
  location_fresh: boolean;
  eta_minutes: number | null;
};

export type SupportOrderRecord = {
  id: string;
  customerId: string;
  restaurantId: string;
  status: OrderStatus;
  paymentStatus: PaymentStatus;
  assignedRiderId: string | null;
  createdAt: Date;
  acceptedAt: Date | null;
  readyAt: Date | null;
  pickedUpAt: Date | null;
  deliveryLat: number;
  deliveryLng: number;
  restaurantLat: number;
  restaurantLng: number;
};

export function assertSupportAccess(actor: AuthPrincipal, order: { customerId: string }): void {
  if (actor.role === 'ADMIN') {
    return;
  }
  if (actor.role === 'CUSTOMER' && actor.userId === order.customerId) {
    return;
  }
  throw new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.');
}

export async function loadSupportOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  orderId: string,
): Promise<SupportOrderRecord> {
  const order = await prisma.order.findUnique({
    where: { id: orderId },
    include: { restaurant: { select: { lat: true, lng: true } } },
  });
  if (!order) {
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
  }
  assertSupportAccess(actor, order);
  return {
    id: order.id,
    customerId: order.customerId,
    restaurantId: order.restaurantId,
    status: order.status,
    paymentStatus: order.paymentStatus,
    assignedRiderId: order.assignedRiderId,
    createdAt: order.createdAt,
    acceptedAt: order.acceptedAt,
    readyAt: order.readyAt,
    pickedUpAt: order.pickedUpAt,
    deliveryLat: order.deliveryLat,
    deliveryLng: order.deliveryLng,
    restaurantLat: order.restaurant.lat,
    restaurantLng: order.restaurant.lng,
  };
}

export async function getOrderSnapshotTool(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
}): Promise<SupportFacts> {
  const order = await loadSupportOrder(options.prisma, options.actor, options.orderId);
  const location = await getLatestRiderLocationTool(options);
  const eta = computeEta({
    status: order.status,
    assignedRiderId: order.assignedRiderId,
    locationFresh: location.location_fresh,
    rider: location.rider_location
      ? { lat: location.rider_location.lat, lng: location.rider_location.lng }
      : null,
    restaurant: { lat: order.restaurantLat, lng: order.restaurantLng },
    customer: { lat: order.deliveryLat, lng: order.deliveryLng },
    config: etaConfigFromEnv(options.env),
  });

  return {
    status: order.status,
    payment_status: order.paymentStatus,
    assigned_rider_id: order.assignedRiderId,
    rider_location: location.rider_location,
    last_seen_age_seconds: location.last_seen_age_seconds,
    location_fresh: location.location_fresh,
    eta_minutes: eta.etaMinutes,
  };
}

export async function getOrderTimelineTool(options: {
  prisma: PrismaClient;
  actor: AuthPrincipal;
  orderId: string;
}): Promise<Array<{ sequence: number; event_type: string; created_at: string }>> {
  await loadSupportOrder(options.prisma, options.actor, options.orderId);
  const events = await options.prisma.orderEvent.findMany({
    where: { orderId: options.orderId },
    orderBy: { sequence: 'asc' },
    select: { sequence: true, eventType: true, createdAt: true },
  });
  return events.map((event) => ({
    sequence: event.sequence,
    event_type: event.eventType,
    created_at: event.createdAt.toISOString(),
  }));
}

export async function getLatestRiderLocationTool(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
}): Promise<{
  rider_location: { lat: number; lng: number; received_at: string } | null;
  last_seen_age_seconds: number | null;
  location_fresh: boolean;
}> {
  const order = await loadSupportOrder(options.prisma, options.actor, options.orderId);
  if (!order.assignedRiderId) {
    return { rider_location: null, last_seen_age_seconds: null, location_fresh: false };
  }
  const location = await readRiderLocation(options.redis, order.assignedRiderId);
  if (!location) {
    return { rider_location: null, last_seen_age_seconds: null, location_fresh: false };
  }
  const nowMs = Date.now();
  return {
    rider_location: {
      lat: location.lat,
      lng: location.lng,
      received_at: new Date(location.receivedAtMs).toISOString(),
    },
    last_seen_age_seconds: Math.max(0, Math.floor((nowMs - location.lastSeenMs) / 1000)),
    location_fresh: isRiderLocationFresh(
      location.lastSeenMs,
      nowMs,
      options.env.RIDER_OFFLINE_SECONDS,
    ),
  };
}

export async function classifyOrderDelayTool(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
}): Promise<DelayClassification> {
  const order = await loadSupportOrder(options.prisma, options.actor, options.orderId);
  const snapshot = await getOrderSnapshotTool(options);
  let riderToRestaurantMinutes: number | null = null;
  if (snapshot.rider_location) {
    riderToRestaurantMinutes = Math.round(
      travelMinutes(
        haversineDistanceKm(snapshot.rider_location, {
          lat: order.restaurantLat,
          lng: order.restaurantLng,
        }),
        etaConfigFromEnv(options.env),
      ),
    );
  }

  return classifyOrderDelay({
    status: order.status,
    paymentStatus: order.paymentStatus,
    assignedRiderId: order.assignedRiderId,
    createdAt: order.createdAt,
    acceptedAt: order.acceptedAt,
    readyAt: order.readyAt,
    pickedUpAt: order.pickedUpAt,
    lastSeenAgeSeconds: snapshot.last_seen_age_seconds,
    locationFresh: snapshot.location_fresh,
    riderToRestaurantMinutes,
    etaMinutes: snapshot.eta_minutes,
    thresholds: {
      paymentWaitSeconds: options.env.DELAY_PAYMENT_WAIT_SECONDS,
      prepMinutes: options.env.DEFAULT_PREP_MINUTES,
      dispatchWaitSeconds: options.env.DELAY_DISPATCH_WAIT_SECONDS,
      riderOfflineSeconds: options.env.RIDER_OFFLINE_SECONDS,
      travelToleranceMinutes: options.env.DELAY_TRAVEL_TOLERANCE_MINUTES,
    },
  });
}

export async function executeSupportTool(
  name: string,
  options: {
    prisma: PrismaClient;
    redis: Redis;
    env: Env;
    actor: AuthPrincipal;
    orderId: string;
  },
): Promise<unknown> {
  if (name === 'get_order_snapshot') {
    return await getOrderSnapshotTool(options);
  }
  if (name === 'get_order_timeline') {
    return await getOrderTimelineTool(options);
  }
  if (name === 'get_latest_rider_location') {
    return await getLatestRiderLocationTool(options);
  }
  if (name === 'classify_order_delay') {
    return await classifyOrderDelayTool(options);
  }
  throw new AppError(422, 'VALIDATION_ERROR', 'The requested support tool is not allowed.');
}
