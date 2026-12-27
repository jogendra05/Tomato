import { Prisma, type PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { getLogger } from '../../shared/observability/logger.js';
import { EARTH_RADIUS_KM, haversineDistanceKm, type Coordinates } from '../tracking/eta.js';
import { planBatchRoute, type BatchRoute, type OrderTrip } from './batch-route.js';
import type { NearbyRider } from './candidates.js';
import {
  rankRiders,
  summarizeZones,
  zoneOf,
  type OrderZone,
  type ScoredRider,
  type SurgeCandidate,
  type SurgeConfig,
  type ZoneState,
} from './surge.js';

/** Bounds the partner search of one dispatch. */
const MAX_PARTNERS = 50;
/** Partners passed on to the reservation, which takes the first one nobody else is changing. */
const MAX_PLANNED_BATCHES = 5;

export type Ranking = { orderZone: OrderZone; riders: ScoredRider[] };

export type BatchPlan = Ranking & {
  partnerId: string;
  /** Index 0 is the order being dispatched, 1 its partner. */
  route: BatchRoute;
  betweenPickupsKm: number;
};

export type DispatchPlan = {
  single: Ranking;
  /** Best first. Empty when the order has to go alone. */
  batches: BatchPlan[];
  /** Riders left out of this search because their own zone needs them. */
  heldRiders: number;
};

type Partner = { id: string; trip: OrderTrip };
type Demand = {
  loads: ReadonlyMap<string, { active: number; capacity: number }>;
  waiting: Array<Coordinates & { orders: number }>;
  partners: Partner[];
};

/** Order `o` waits for a rider and may be offered now. Exhausted orders belong to an operator. */
export const WAITS_FOR_RIDER = Prisma.sql`
  o.status = 'READY' AND o.payment_status = 'SUCCEEDED'
  AND o.dispatch_status IN ('QUEUED', 'WAITING_FOR_RIDER')
  AND o.assigned_rider_id IS NULL
  AND NOT EXISTS (
    SELECT 1 FROM offers active
    WHERE active.order_id = o.id AND active.status IN ('PENDING', 'ACCEPTED')
  )`;

/**
 * Order `o` was already part of a batch in this round. It then goes alone, so that riders who do
 * not want two orders cannot use up its chances.
 */
export const BATCH_TRIED = Prisma.sql`
  EXISTS (
    SELECT 1 FROM offers earlier
    WHERE earlier.order_id = o.id AND earlier.dispatch_round = o.dispatch_round
      AND earlier.batch_id IS NOT NULL
  )`;

/**
 * Restaurant `re` lies in the smallest square of coordinates that contains the circle around the
 * point. It continues on the other side of the 180th meridian, and spans all longitudes if the
 * circle contains a pole.
 */
export function isNear(point: Coordinates, km: number): Prisma.Sql {
  const angle = km / EARTH_RADIUS_KM;
  const lat = (angle * 180) / Math.PI;
  const inLatitude = Prisma.sql`re.lat BETWEEN ${point.lat - lat} AND ${point.lat + lat}`;
  if (Math.abs(point.lat) + lat >= 90) {
    return inLatitude;
  }
  const lng = (Math.asin(Math.sin(angle) / Math.cos((point.lat * Math.PI) / 180)) * 180) / Math.PI;
  const [west, east] = [point.lng - lng, point.lng + lng];
  const inLongitude =
    west < -180
      ? Prisma.sql`(re.lng <= ${east} OR re.lng >= ${west + 360})`
      : east > 180
        ? Prisma.sql`(re.lng >= ${west} OR re.lng <= ${east - 360})`
        : Prisma.sql`re.lng BETWEEN ${west} AND ${east}`;
  return Prisma.sql`${inLatitude} AND ${inLongitude}`;
}

/** How far around the radius riders and orders are counted, so that no zone is cut at the edge. */
export function zoneMarginKm(env: Env): number {
  return env.SURGE_ENABLED ? env.SURGE_ZONE_KM * Math.SQRT2 : 0;
}

/** Rider loads, waiting orders by restaurant and possible partners, in one statement. */
async function readDemand(
  prisma: PrismaClient,
  options: {
    env: Env;
    orderId: string;
    pickup: Coordinates;
    riderIds: string[];
    findPartners: boolean;
  },
): Promise<Demand> {
  const { env, orderId, pickup } = options;
  const [row] = await prisma.$queryRaw<
    Array<{
      riders: Array<{ id: string; active: number; capacity: number }>;
      waiting: Array<Coordinates & { orders: number }>;
      partners: Array<{
        id: string;
        pickup_lat: number;
        pickup_lng: number;
        delivery_lat: number;
        delivery_lng: number;
      }>;
    }>
  >`
    SELECT
      (
        SELECT COALESCE(json_agg(json_build_object(
          'id', r.user_id, 'active', r.active_load, 'capacity', r.capacity)), '[]')
        FROM riders r
        INNER JOIN users u ON u.id = r.user_id
        WHERE r.user_id = ANY(${options.riderIds}::uuid[]) AND r.is_active AND u.is_active
      ) AS riders,
      (
        SELECT COALESCE(json_agg(demand), '[]') FROM (
          SELECT re.lat, re.lng, COUNT(*)::int AS orders
          FROM orders o
          INNER JOIN restaurants re ON re.user_id = o.restaurant_id
          WHERE ${env.SURGE_ENABLED} AND o.id <> ${orderId}::uuid AND ${WAITS_FOR_RIDER}
            AND ${isNear(pickup, env.DISPATCH_RADIUS_KM + zoneMarginKm(env))}
          GROUP BY re.user_id
        ) demand
      ) AS waiting,
      (
        SELECT COALESCE(json_agg(partner), '[]') FROM (
          SELECT o.id, re.lat AS pickup_lat, re.lng AS pickup_lng, o.delivery_lat, o.delivery_lng
          FROM orders o
          INNER JOIN restaurants re ON re.user_id = o.restaurant_id
          WHERE ${options.findPartners} AND o.id <> ${orderId}::uuid AND ${WAITS_FOR_RIDER}
            AND NOT ${BATCH_TRIED}
            -- A restaurant further away than the allowed detour can never fit.
            AND ${isNear(pickup, env.DISPATCH_BATCH_MAX_DETOUR_KM + 0.01)}
          ORDER BY o.ready_at, o.id
          LIMIT ${MAX_PARTNERS}
        ) partner
      ) AS partners
  `;
  return {
    loads: new Map(row!.riders.map(({ id, active, capacity }) => [id, { active, capacity }])),
    waiting: row!.waiting,
    partners: row!.partners.map((partner) => ({
      id: partner.id,
      trip: {
        pickup: { lat: partner.pickup_lat, lng: partner.pickup_lng },
        delivery: { lat: partner.delivery_lat, lng: partner.delivery_lng },
      },
    })),
  };
}

function surgeConfig(env: Env): SurgeConfig {
  return {
    zoneKm: env.SURGE_ZONE_KM,
    weightKm: env.SURGE_WEIGHT_KM,
    maxPenaltyKm: env.SURGE_MAX_PENALTY_KM,
    pressureTolerance: env.SURGE_PRESSURE_TOLERANCE,
  };
}

/** The same zones without one of the waiting orders, because it is about to be offered. */
function withoutOrder(
  zones: ReadonlyMap<string, ZoneState>,
  zone: string,
): ReadonlyMap<string, ZoneState> {
  const state = zones.get(zone);
  return state && state.orders > 0
    ? new Map(zones).set(zone, { ...state, orders: state.orders - 1 })
    : zones;
}

/** Turns positions, loads and waiting orders into ranked riders. Changes nothing. */
export function planFromDemand(options: {
  env: Env;
  trip: OrderTrip;
  riders: readonly NearbyRider[];
  /** Null if it could not be read. Then the nearest rider gets the order alone. */
  demand: Demand | null;
  /** On its first search an order leaves riders to a zone that needs them for its own orders. */
  firstSearch: boolean;
}): DispatchPlan {
  const { env, trip, demand } = options;
  const config = surgeConfig(env);
  const known: SurgeCandidate[] = options.riders.flatMap((rider) => {
    const load = demand?.loads.get(rider.id);
    // PostgreSQL knows no active rider with this id.
    return demand && !load ? [] : [{ ...rider, load }];
  });
  const zones =
    demand && env.SURGE_ENABLED
      ? summarizeZones(demand.waiting, known, config.zoneKm)
      : new Map<string, ZoneState>();
  const inRadius = known.filter((rider) => rider.distanceKm <= env.DISPATCH_RADIUS_KM);

  const all = rankRiders(trip.pickup, inRadius, zones, config);
  const usable = (rider: ScoredRider): boolean => !(options.firstSearch && rider.held);
  const single: Ranking = { orderZone: all.orderZone, riders: all.riders.filter(usable) };
  const bestSingleKm =
    single.riders.find((rider) => (rider.load ?? 0) < (rider.capacity ?? 1))?.scoreKm ?? Infinity;

  // Only a rider without other stops can follow the planned route.
  const idle = inRadius.filter((rider) => rider.load?.active === 0 && rider.load.capacity >= 2);
  const batches: BatchPlan[] = [];
  if (demand && idle.length > 0) {
    const fitting = demand.partners
      .flatMap((partner) => {
        const route = planBatchRoute(trip, partner.trip, env.DISPATCH_BATCH_MAX_DETOUR_KM);
        return route ? [{ partner, route }] : [];
      })
      // Stable, so partners that save the same keep their order: longest waiting first.
      .sort((left, right) => right.route.savedKm - left.route.savedKm);
    for (const { partner, route } of fitting) {
      if (batches.length === MAX_PLANNED_BATCHES) {
        break;
      }
      const startsHere = route.pickupOrder[0] === 0;
      const riders = idle.flatMap((rider) => {
        const partnerKm = haversineDistanceKm(rider.position, partner.trip.pickup);
        return partnerKm <= env.DISPATCH_RADIUS_KM
          ? [{ ...rider, distanceKm: startsHere ? rider.distanceKm : partnerKm }]
          : [];
      });
      const ranked = rankRiders(
        startsHere ? trip.pickup : partner.trip.pickup,
        riders,
        env.SURGE_ENABLED ? withoutOrder(zones, zoneOf(partner.trip.pickup, config.zoneKm)) : zones,
        config,
      );
      const worthwhile = ranked.riders.filter(
        (rider) => usable(rider) && rider.scoreKm <= bestSingleKm + route.savedKm,
      );
      if (worthwhile.length > 0) {
        batches.push({
          orderZone: ranked.orderZone,
          riders: worthwhile,
          partnerId: partner.id,
          route,
          betweenPickupsKm: haversineDistanceKm(trip.pickup, partner.trip.pickup),
        });
      }
    }
  }
  return { single, batches, heldRiders: all.riders.length - single.riders.length };
}

export async function planDispatch(options: {
  prisma: PrismaClient;
  env: Env;
  orderId: string;
  trip: OrderTrip;
  riders: readonly NearbyRider[];
  firstSearch: boolean;
  mayBatch: boolean;
}): Promise<DispatchPlan> {
  const { env, prisma, orderId, trip } = options;
  let demand: Demand | null = null;
  const findPartners = env.DISPATCH_BATCHING_ENABLED && options.mayBatch;
  if (options.riders.length > 0 && (env.SURGE_ENABLED || findPartners)) {
    try {
      demand = await readDemand(prisma, {
        env,
        orderId,
        pickup: trip.pickup,
        riderIds: options.riders.map((rider) => rider.id),
        findPartners,
      });
    } catch (error: unknown) {
      getLogger().warn(
        { err: error, order_id: orderId },
        'Dispatch could not read demand; using the nearest rider',
      );
    }
  }
  return planFromDemand({ ...options, demand });
}
