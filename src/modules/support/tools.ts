import type { Order, Prisma, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { AppError } from '../../shared/errors/app-error.js';
import { isDependencyUnavailable } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { getLogger } from '../../shared/observability/logger.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { computeEta, travelMinutes, haversineDistanceKm } from '../tracking/eta.js';
import { readRiderLocation, type RiderLocationSnapshot } from '../tracking/location-read.js';
import { isTrackingOver } from '../tracking/order-state.js';
import { etaConfigFromEnv } from '../tracking/snapshot.service.js';
import { classifyOrderDelay, type DelayClassification } from './delay.js';

export const SUPPORT_TOOL_NAMES = [
  'get_order_snapshot',
  'get_order_timeline',
  'get_latest_rider_location',
  'classify_order_delay',
] as const;

/** Orders checked for one reading of the operations list, and how old they may be. */
const MAX_LATE_PAID_ORDERS = 500;
const LATE_PAID_MAX_AGE_MS = 24 * 3_600_000;
const MAX_LATE_UNPAID_ORDERS = 100;
const LATE_UNPAID_MAX_AGE_MS = 3_600_000;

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

export type SupportToolOptions = {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
};

/** Everything one answer is based on, read once, so its facts and its delay always agree. */
export type SupportReport = {
  facts: SupportFacts;
  delay: DelayClassification;
  /** The order needs an operator, so nothing will happen by itself. */
  needsOperator: boolean;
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

/** Null when unknown. Support still answers from PostgreSQL while Redis is down. */
async function readLocation(
  redis: Redis,
  order: Pick<Order, 'status' | 'assignedRiderId'>,
): Promise<RiderLocationSnapshot | null> {
  if (!order.assignedRiderId || isTrackingOver(order.status)) {
    return null;
  }
  try {
    return await readRiderLocation(redis, order.assignedRiderId);
  } catch (error: unknown) {
    if (!isDependencyUnavailable(error)) {
      throw error;
    }
    getLogger().warn({ err: error }, 'Support answers without a rider location');
    return null;
  }
}

const reportInclude = {
  restaurant: { select: { lat: true, lng: true } },
  offers: {
    where: { status: 'ACCEPTED' },
    select: { acceptedAt: true, createdAt: true, pickupTravelMinutes: true },
  },
} satisfies Prisma.OrderInclude;

type ReportOrder = Prisma.OrderGetPayload<{ include: typeof reportInclude }>;

/** Checks access, then reads the order from PostgreSQL and its rider's location from Redis. */
export async function readSupportReport(options: SupportToolOptions): Promise<SupportReport> {
  const order = await options.prisma.order.findUnique({
    where: { id: options.orderId },
    include: reportInclude,
  });
  if (!order) {
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
  }
  assertSupportAccess(options.actor, order);

  return buildReport(order, await readLocation(options.redis, order), options.env);
}

/**
 * Open orders that are late now, oldest first. Paid and unpaid orders have separate limits, so that
 * abandoned unpaid orders cannot hide the others. Orders that wait for an operator were recorded
 * when they were handed over.
 */
export async function findLateOrders(
  options: Pick<SupportToolOptions, 'prisma' | 'redis' | 'env'>,
): Promise<Array<{ orderId: string; delay: DelayClassification }>> {
  const now = Date.now();
  const unpaidUntil = now - options.env.DELAY_PAYMENT_WAIT_SECONDS * 1000;
  const [paid, unpaid] = await Promise.all([
    options.prisma.order.findMany({
      where: {
        status: { notIn: ['DELIVERED', 'CANCELLED'] },
        paymentStatus: 'SUCCEEDED',
        opsAttentionReason: null,
        createdAt: { gt: new Date(now - LATE_PAID_MAX_AGE_MS) },
      },
      include: reportInclude,
      orderBy: { createdAt: 'asc' },
      take: MAX_LATE_PAID_ORDERS,
    }),
    options.prisma.order.findMany({
      where: {
        status: 'PLACED',
        paymentStatus: { not: 'SUCCEEDED' },
        createdAt: {
          gt: new Date(unpaidUntil - LATE_UNPAID_MAX_AGE_MS),
          lte: new Date(unpaidUntil),
        },
      },
      include: reportInclude,
      orderBy: { createdAt: 'asc' },
      take: MAX_LATE_UNPAID_ORDERS,
    }),
  ]);
  const orders = [...paid, ...unpaid];
  const delays = await Promise.all(
    orders.map(async (order) => ({
      orderId: order.id,
      delay: buildReport(order, await readLocation(options.redis, order), options.env).delay,
    })),
  );
  return delays.filter(
    ({ delay }) => delay.reason_code !== 'NOT_DELAYED' && delay.reason_code !== 'UNKNOWN',
  );
}

function buildReport(
  order: ReportOrder,
  location: RiderLocationSnapshot | null,
  env: Env,
): SupportReport {
  const now = new Date();
  const config = etaConfigFromEnv(env);
  const customer = { lat: order.deliveryLat, lng: order.deliveryLng };
  const locationFresh =
    location !== null &&
    isRiderLocationFresh(location.lastSeenMs, now.getTime(), env.RIDER_OFFLINE_SECONDS);
  const facts: SupportFacts = {
    status: order.status,
    payment_status: order.paymentStatus,
    assigned_rider_id: order.assignedRiderId,
    rider_location: location && {
      lat: location.lat,
      lng: location.lng,
      received_at: new Date(location.receivedAtMs).toISOString(),
    },
    last_seen_age_seconds:
      location && Math.max(0, Math.floor((now.getTime() - location.lastSeenMs) / 1000)),
    location_fresh: locationFresh,
    eta_minutes: computeEta({
      status: order.status,
      assignedRiderId: order.assignedRiderId,
      locationFresh,
      rider: location,
      restaurant: order.restaurant,
      customer,
      config,
      now,
    }).etaMinutes,
  };
  const assignment = order.offers[0];

  return {
    facts,
    needsOperator: order.opsAttentionReason !== null,
    delay: classifyOrderDelay({
      status: order.status,
      paymentStatus: order.paymentStatus,
      assignedRiderId: order.assignedRiderId,
      createdAt: order.createdAt,
      acceptDeadlineAt: order.acceptDeadlineAt,
      acceptedAt: order.acceptedAt,
      readyAt: order.readyAt,
      // Older versions accepted both orders of a batch at once, the second without a time.
      assignedAt: assignment?.acceptedAt ?? assignment?.createdAt ?? null,
      pickedUpAt: order.pickedUpAt,
      lastSeenAgeSeconds: facts.last_seen_age_seconds,
      locationFresh,
      pickupTravelMinutes: assignment?.pickupTravelMinutes ?? null,
      tripMinutes: travelMinutes(haversineDistanceKm(order.restaurant, customer), config),
      etaMinutes: facts.eta_minutes,
      now,
      thresholds: {
        paymentWaitSeconds: env.DELAY_PAYMENT_WAIT_SECONDS,
        prepMinutes: env.DEFAULT_PREP_MINUTES,
        dispatchWaitSeconds: env.DELAY_DISPATCH_WAIT_SECONDS,
        riderOfflineSeconds: env.RIDER_OFFLINE_SECONDS,
        travelToleranceMinutes: env.DELAY_TRAVEL_TOLERANCE_MINUTES,
        pickupBufferMinutes: env.ETA_PICKUP_BUFFER_MINUTES,
      },
    }),
  };
}

async function readTimeline(
  options: SupportToolOptions,
): Promise<Array<{ sequence: number; event_type: string; created_at: string }>> {
  const order = await options.prisma.order.findUnique({
    where: { id: options.orderId },
    select: {
      customerId: true,
      events: {
        orderBy: { sequence: 'asc' },
        select: { sequence: true, eventType: true, createdAt: true },
      },
    },
  });
  if (!order) {
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
  }
  assertSupportAccess(options.actor, order);
  return order.events.map((event) => ({
    sequence: event.sequence,
    event_type: event.eventType,
    created_at: event.createdAt.toISOString(),
  }));
}

/** Runs one tool for the model. Every tool checks access itself and always reads current data. */
export async function executeSupportTool(
  name: string,
  options: SupportToolOptions,
): Promise<unknown> {
  switch (name) {
    case 'get_order_snapshot':
      return (await readSupportReport(options)).facts;
    case 'get_order_timeline':
      return await readTimeline(options);
    case 'get_latest_rider_location': {
      const { facts } = await readSupportReport(options);
      return {
        rider_location: facts.rider_location,
        last_seen_age_seconds: facts.last_seen_age_seconds,
        location_fresh: facts.location_fresh,
      };
    }
    case 'classify_order_delay':
      return (await readSupportReport(options)).delay;
    default:
      throw new AppError(422, 'VALIDATION_ERROR', 'The requested support tool is not allowed.');
  }
}
