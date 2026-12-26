import { describe, expect, it } from 'vitest';
import {
  rankRiders,
  summarizeZones,
  zoneOf,
  type SurgeCandidate,
  type SurgeConfig,
} from '../src/modules/dispatch/surge.js';

const CONFIG: SurgeConfig = { zoneKm: 2, weightKm: 0.5, maxPenaltyKm: 2, pressureTolerance: 1 };
const STEP = 2 / 111.32;
/** Middle of the zone `row` steps north of the equator. */
const zone = (row: number) => ({ lat: (row + 0.5) * STEP, lng: STEP / 2 });

function riders(
  row: number,
  count: number,
  distanceKm: number,
  load = { active: 0, capacity: 1 },
): SurgeCandidate[] {
  return Array.from({ length: count }, (_, index) => ({
    id: `${row}-${String(index).padStart(2, '0')}`,
    distanceKm: distanceKm + index * 0.001,
    position: zone(row),
    load,
  }));
}

function rank(pickupRow: number, all: SurgeCandidate[], orders: Array<[number, number]>) {
  const waiting = orders.map(([row, count]) => ({ ...zone(row), orders: count }));
  return rankRiders(zone(pickupRow), all, summarizeZones(waiting, all, 2), CONFIG).riders;
}

describe('surge ranking', () => {
  it('keeps riders of a busy zone for it when a quiet zone has riders of its own', () => {
    const all = [...riders(0, 3, 0.5), ...riders(1, 12, 1.5)];
    // Area A: 30 orders, 3 riders. Area B: 5 orders, 12 riders. The order is one of B's.
    const ranked = rank(1, all, [
      [0, 30],
      [1, 4],
    ]);
    expect(ranked[0]!.id).toBe('1-00');
    expect(ranked.find((rider) => rider.id === '0-00')!.surgePenaltyKm).toBe(2);
    // Without demand the closer rider wins.
    expect(rank(1, all, [])[0]!.id).toBe('0-00');
  });

  it('lets a quiet zone help a busy one, but keeps the riders its own orders need', () => {
    let helpers = riders(1, 12, 1.5);
    let hotOrders = 27;
    let taken = 0;
    for (;;) {
      const next = rank(0, helpers, [
        [0, hotOrders],
        [1, 5],
      ]).find((rider) => !rider.held);
      if (!next) {
        break;
      }
      helpers = helpers.filter((rider) => rider.id !== next.id);
      hotOrders -= 1;
      taken += 1;
    }
    expect(taken).toBe(7);
    expect(helpers).toHaveLength(5);
  });

  it('spares the last free rider of a zone when another zone can help', () => {
    const all = [...riders(1, 1, 1), ...riders(-1, 3, 1.5)];
    const ranked = rank(0, all, [[0, 10]]);
    expect(ranked[0]!.id).toBe('-1-00');
    expect(ranked.at(-1)).toMatchObject({ id: '1-00', surgePenaltyKm: 2, held: false });
  });

  it('takes the nearest rider when pressure is comparable', () => {
    const all = [
      ...riders(0, 1, 1.5, { active: 0, capacity: 5 }),
      ...riders(1, 1, 0.2, { active: 0, capacity: 5 }),
    ];
    const ranked = rank(0, all, [
      [0, 5],
      [1, 5],
    ]);
    expect(ranked.map((rider) => [rider.id, rider.surgePenaltyKm])).toEqual([
      ['1-00', 0],
      ['0-00', 0],
    ]);
  });

  it('follows changing demand', () => {
    const all = [...riders(0, 1, 0.5), ...riders(1, 2, 1)];
    const best = (orders: number): string => rank(1, all, [[0, orders]])[0]!.id;
    expect(best(1)).toBe('0-00');
    expect(best(20)).toBe('1-00');
  });

  it('counts free places, not riders, and breaks ties by load', () => {
    const [busy, idle] = [
      riders(0, 1, 1, { active: 1, capacity: 2 })[0]!,
      { ...riders(0, 1, 1, { active: 0, capacity: 2 })[0]!, id: 'idle' },
    ];
    expect(summarizeZones([], [busy, idle], 2).get(zoneOf(zone(0), 2))!.freeSlots).toBe(3);
    expect(rank(0, [busy, idle], [])[0]!.id).toBe('idle');
  });

  it('falls back to distance for riders without data and never drops one', () => {
    const all = riders(0, 1, 1).concat(riders(1, 2, 0.5).map((r) => ({ ...r, load: undefined })));
    const ranked = rank(0, all, [[1, 50]]);
    expect(ranked).toHaveLength(3);
    expect(ranked[0]).toMatchObject({ surgePenaltyKm: 0, load: null });
  });

  it('uses zones of about the configured size at every latitude', () => {
    for (const lat of [0, 19, 45, -60, 84.9]) {
      const start = zoneOf({ lat, lng: 10 }, 2);
      const kmPerDegree = 111.32 * Math.cos((lat * Math.PI) / 180);
      expect(zoneOf({ lat, lng: 10 + 2.1 / kmPerDegree }, 2)).not.toBe(start);
      expect(zoneOf({ lat: lat + 2.1 / 111.32, lng: 10 }, 2)).not.toBe(start);
    }
  });

  it('has one zone across the 180th meridian, at most two cells wide', () => {
    for (const lat of [0, -16.8, 52, 71, 85.05]) {
      for (const zoneKm of [0.5, 2, 7]) {
        const seam = zoneOf({ lat, lng: 180 }, zoneKm);
        const kmPerDegree = 111.32 * Math.cos((lat * Math.PI) / 180);
        const near = 0.001 / kmPerDegree;
        expect(zoneOf({ lat, lng: -180 }, zoneKm)).toBe(seam);
        expect(zoneOf({ lat, lng: 180 - near }, zoneKm)).toBe(seam);
        expect(zoneOf({ lat, lng: -180 + near }, zoneKm)).toBe(seam);
        const beyond = (zoneKm * 1.05) / kmPerDegree;
        expect(zoneOf({ lat, lng: 180 - beyond }, zoneKm)).not.toBe(seam);
        expect(zoneOf({ lat, lng: -180 + beyond }, zoneKm)).not.toBe(seam);
      }
    }
  });
});
