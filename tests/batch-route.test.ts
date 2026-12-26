import { describe, expect, it } from 'vitest';
import { planBatchRoute, type OrderTrip } from '../src/modules/dispatch/batch-route.js';

const KM = 1 / 111.19;
/** Kilometres north and east of a point on the equator, where both scales are equal. */
const at = (north: number, east = 0) => ({ lat: north * KM, lng: 20 + east * KM });
const trip = (from: [number, number?], to: [number, number?]): OrderTrip => ({
  pickup: at(...from),
  delivery: at(...to),
});

describe('batch route', () => {
  it('joins two trips in the same direction and visits both restaurants first', () => {
    const route = planBatchRoute(trip([0], [3]), trip([0.5], [3.5]), 2)!;
    expect(route.pickupOrder).toEqual([0, 1]);
    expect(route.deliveryOrder).toEqual([0, 1]);
    expect(route.routeKm).toBeCloseTo(3.5, 2);
    expect(route.savedKm).toBeCloseTo(2.5, 2);
    expect(route.detourKm).toBeCloseTo(0.5, 2);
  });

  it('gives the same route whichever order asks', () => {
    const [a, b] = [trip([0], [3]), trip([0.5, 0.2], [3.5, -0.3])];
    const forward = planBatchRoute(a, b, 2)!;
    const backward = planBatchRoute(b, a, 2)!;
    expect(backward.routeKm).toBeCloseTo(forward.routeKm, 9);
    expect(backward.pickupOrder).toEqual(forward.pickupOrder.map((index) => 1 - index));
  });

  it('refuses opposite directions from one restaurant, however close the orders are', () => {
    expect(planBatchRoute(trip([0], [1]), trip([0], [-1]), 100)).toBeNull();
    expect(planBatchRoute(trip([0], [0.3]), trip([0], [-0.3]), 100)).toBeNull();
  });

  it('counts the way from the first restaurant for the order at the second one', () => {
    // Order 2 would wait for a rider who first drives 6 km to the other restaurant.
    const [long, short] = [trip([0], [8]), trip([6], [10])];
    expect(planBatchRoute(long, short, 2)).toBeNull();
    expect(planBatchRoute(long, short, 6.1)?.detourKm).toBeCloseTo(6, 1);
  });

  it('obeys the configured detour', () => {
    const [a, b] = [trip([0], [4]), trip([0, 1], [4, 1])];
    const needed = planBatchRoute(a, b, 100)!.detourKm;
    expect(planBatchRoute(a, b, needed - 0.01)).toBeNull();
    expect(planBatchRoute(a, b, needed + 0.01)).not.toBeNull();
  });

  it('refuses trips that save nothing, and invalid coordinates', () => {
    expect(planBatchRoute(trip([0], [0]), trip([0], [0]), 2)).toBeNull();
    const good = trip([0], [3]);
    for (const lat of [Number.NaN, Infinity, 91]) {
      expect(planBatchRoute(good, { ...good, delivery: { lat, lng: 20 } }, 2)).toBeNull();
    }
    expect(planBatchRoute({ ...good, pickup: { lat: 0, lng: 181 } }, good, 2)).toBeNull();
  });
});
