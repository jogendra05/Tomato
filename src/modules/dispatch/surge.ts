import type { Coordinates } from '../tracking/eta.js';

const KM_PER_DEGREE_LATITUDE = 111.32;
/** Near the poles a degree of longitude has almost no width. */
const MIN_LONGITUDE_SCALE = 0.01;

export type SurgeConfig = {
  zoneKm: number;
  /** Extra kilometres per unit of pressure difference. */
  weightKm: number;
  /** The most that pressure can add. A rider this much closer always wins. */
  maxPenaltyKm: number;
  /** Differences up to this count as comparable. */
  pressureTolerance: number;
};

/** Other orders that wait for a rider, and places that riders in the zone still have free. */
export type ZoneState = { orders: number; freeSlots: number };

export type SurgeCandidate = {
  id: string;
  distanceKm: number;
  position: Coordinates;
  /** Undefined if PostgreSQL returned nothing for the rider. */
  load?: { active: number; capacity: number };
};

export type ScoredRider = {
  id: string;
  distanceKm: number;
  scoreKm: number;
  surgePenaltyKm: number;
  zone: string;
  zoneOrders: number;
  zoneFreeSlots: number;
  zonePressure: number;
  /** The rider's zone needs the rider for its own waiting orders. */
  held: boolean;
  load: number | null;
  capacity: number | null;
};

export type OrderZone = ZoneState & { zone: string; pressure: number };

/**
 * Cell of a fixed grid whose cells are about `zoneKm` wide and high. A row does not divide into
 * whole cells, so the two pieces that meet at the 180th meridian count as one cell, which is up to
 * twice as wide.
 */
export function zoneOf(point: Coordinates, zoneKm: number): string {
  const latStep = zoneKm / KM_PER_DEGREE_LATITUDE;
  const row = Math.floor(point.lat / latStep);
  // The middle of the row, so that every point of a row uses the same step.
  const scale = Math.cos(((row + 0.5) * latStep * Math.PI) / 180);
  const lngStep = latStep / Math.max(MIN_LONGITUDE_SCALE, scale);
  const first = Math.floor(-180 / lngStep);
  const column = Math.floor(point.lng / lngStep);
  return `${row}:${column >= -first - 1 ? first : column}`;
}

/** Orders per free place. The 1 keeps empty zones comparable and avoids a division by zero. */
export function pressure(orders: number, freeSlots: number): number {
  return (orders + 1) / (Math.max(0, freeSlots) + 1);
}

function freeSlots(rider: SurgeCandidate): number {
  return rider.load ? Math.max(0, rider.load.capacity - rider.load.active) : 0;
}

/** Counts demand and supply by zone. `riders` must already be limited to fresh, active ones. */
export function summarizeZones(
  waiting: ReadonlyArray<Coordinates & { orders: number }>,
  riders: readonly SurgeCandidate[],
  zoneKm: number,
): ReadonlyMap<string, ZoneState> {
  const zones = new Map<string, ZoneState>();
  const at = (point: Coordinates): ZoneState => {
    const key = zoneOf(point, zoneKm);
    let zone = zones.get(key);
    if (!zone) {
      zone = { orders: 0, freeSlots: 0 };
      zones.set(key, zone);
    }
    return zone;
  };
  waiting.forEach((pickup) => {
    at(pickup).orders += pickup.orders;
  });
  riders.forEach((rider) => {
    at(rider.position).freeSlots += freeSlots(rider);
  });
  return zones;
}

/**
 * Sorts riders for one pickup, best first. The score is the distance plus a penalty that depends on
 * how much the rider's zone and the pickup's zone need riders:
 * - about equally: no penalty, so the nearest rider wins;
 * - the rider's zone more: a penalty that grows with the difference;
 * - the pickup's zone more: riders may go there, but the last free place of a zone costs the
 *   maximum, and riders a zone needs for its own waiting orders are marked as held.
 * No rider is removed. The caller decides how long it respects `held`.
 */
export function rankRiders(
  pickup: Coordinates,
  riders: readonly SurgeCandidate[],
  zones: ReadonlyMap<string, ZoneState>,
  config: SurgeConfig,
): { orderZone: OrderZone; riders: ScoredRider[] } {
  const empty: ZoneState = { orders: 0, freeSlots: 0 };
  const orderZone = zoneOf(pickup, config.zoneKm);
  const orderState = zones.get(orderZone) ?? empty;
  const orderPressure = pressure(orderState.orders, orderState.freeSlots);

  const scored = riders.map((rider): ScoredRider => {
    const zone = zoneOf(rider.position, config.zoneKm);
    const state = zones.get(zone) ?? empty;
    const zonePressure = pressure(state.orders, state.freeSlots);
    const difference = zone === orderZone || !rider.load ? 0 : zonePressure - orderPressure;
    const slotsLeft = state.freeSlots - freeSlots(rider);
    let surgePenaltyKm = 0;
    let held = false;
    if (difference > config.pressureTolerance) {
      surgePenaltyKm = Math.min(
        config.maxPenaltyKm,
        (difference - config.pressureTolerance) * config.weightKm,
      );
    } else if (difference < -config.pressureTolerance) {
      held = slotsLeft < state.orders;
      surgePenaltyKm = slotsLeft <= 0 ? config.maxPenaltyKm : 0;
    }
    return {
      id: rider.id,
      distanceKm: rider.distanceKm,
      scoreKm: rider.distanceKm + surgePenaltyKm,
      surgePenaltyKm,
      zone,
      zoneOrders: state.orders,
      zoneFreeSlots: state.freeSlots,
      zonePressure,
      held,
      load: rider.load?.active ?? null,
      capacity: rider.load?.capacity ?? null,
    };
  });
  const loadRatio = (rider: ScoredRider): number =>
    rider.load !== null && rider.capacity ? rider.load / rider.capacity : 0;
  scored.sort(
    (left, right) =>
      left.scoreKm - right.scoreKm ||
      loadRatio(left) - loadRatio(right) ||
      left.distanceKm - right.distanceKm ||
      (left.id < right.id ? -1 : 1),
  );
  return { orderZone: { zone: orderZone, ...orderState, pressure: orderPressure }, riders: scored };
}
