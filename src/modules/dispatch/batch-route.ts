import { isRedisGeoLatitude, MAX_LONGITUDE, MIN_LONGITUDE } from '../../shared/geo/coordinates.js';
import { haversineDistanceKm, type Coordinates } from '../tracking/eta.js';

/** One order's trip: from its restaurant to its customer. */
export type OrderTrip = { pickup: Coordinates; delivery: Coordinates };

export type BatchRoute = {
  /** Which order is picked up first and second: 0 is the first argument, 1 the second. */
  pickupOrder: readonly [0 | 1, 0 | 1];
  deliveryOrder: readonly [0 | 1, 0 | 1];
  /** From the first pickup to the last delivery. */
  routeKm: number;
  /** Saved against two riders who each make one trip. */
  savedKm: number;
  /**
   * The most that one order loses: distance from the first pickup to its delivery, minus its direct
   * distance. The first pickup counts for both, because the second restaurant waits for it.
   */
  detourKm: number;
};

/** Below this a batch only makes one customer wait. Also refuses trips without any length. */
const MIN_SAVED_KM = 0.1;
/** Absorbs rounding. */
const TOLERANCE_KM = 1e-6;

/** Both pickups come before both deliveries. Any other sequence is two separate trips. */
const SEQUENCES = [
  { pickupOrder: [0, 1], deliveryOrder: [0, 1] },
  { pickupOrder: [0, 1], deliveryOrder: [1, 0] },
  { pickupOrder: [1, 0], deliveryOrder: [0, 1] },
  { pickupOrder: [1, 0], deliveryOrder: [1, 0] },
] as const;

function isValidPoint(point: Coordinates): boolean {
  return (
    Number.isFinite(point.lat) &&
    Number.isFinite(point.lng) &&
    isRedisGeoLatitude(point.lat) &&
    point.lng >= MIN_LONGITUDE &&
    point.lng <= MAX_LONGITUDE
  );
}

/**
 * The shortest route on which one rider can serve both orders, or null if they do not fit. They fit
 * if neither order loses more than `maxDetourKm`, and the whole route is shorter than two separate
 * trips. The second rule refuses customers in opposite directions, however close their restaurants
 * are.
 */
export function planBatchRoute(
  first: OrderTrip,
  second: OrderTrip,
  maxDetourKm: number,
): BatchRoute | null {
  const trips = [first, second] as const;
  if (!trips.every((trip) => isValidPoint(trip.pickup) && isValidPoint(trip.delivery))) {
    return null;
  }
  const directKm = trips.map((trip) => haversineDistanceKm(trip.pickup, trip.delivery));
  const separateKm = directKm[0]! + directKm[1]!;
  const betweenPickupsKm = haversineDistanceKm(first.pickup, second.pickup);
  const betweenDeliveriesKm = haversineDistanceKm(first.delivery, second.delivery);

  let best: BatchRoute | null = null;
  for (const { pickupOrder, deliveryOrder } of SEQUENCES) {
    const carryKm = haversineDistanceKm(
      trips[pickupOrder[1]].pickup,
      trips[deliveryOrder[0]].delivery,
    );
    const routeKm = betweenPickupsKm + carryKm + betweenDeliveriesKm;
    const detourKm = Math.max(
      ...([0, 1] as const).map(
        (index) =>
          betweenPickupsKm +
          carryKm +
          (deliveryOrder[1] === index ? betweenDeliveriesKm : 0) -
          directKm[index]!,
      ),
    );
    if (detourKm > maxDetourKm + TOLERANCE_KM || routeKm > separateKm - MIN_SAVED_KM) {
      continue;
    }
    if (!best || routeKm < best.routeKm - TOLERANCE_KM) {
      best = {
        pickupOrder,
        deliveryOrder,
        routeKm,
        savedKm: separateKm - routeKm,
        detourKm: Math.max(0, detourKm),
      };
    }
  }
  return best;
}
