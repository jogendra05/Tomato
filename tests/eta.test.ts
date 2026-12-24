import { describe, expect, it } from 'vitest';
import {
  computeEta,
  etaChangedMaterially,
  haversineDistanceKm,
} from '../src/modules/tracking/eta.js';

const config = {
  avgSpeedKmph: 20,
  roadFactor: 1.3,
  pickupBufferMinutes: 3,
};

const mumbai = { lat: 19.076, lng: 72.8777 };

describe('ETA pure function', () => {
  it('returns zero travel minutes for identical coordinates', () => {
    expect(haversineDistanceKm(mumbai, mumbai)).toBe(0);
  });

  it('returns null when no rider is assigned or the location is stale', () => {
    expect(
      computeEta({
        status: 'READY',
        assignedRiderId: null,
        locationFresh: true,
        rider: mumbai,
        restaurant: mumbai,
        customer: mumbai,
        config,
      }).etaMinutes,
    ).toBeNull();

    expect(
      computeEta({
        status: 'READY',
        assignedRiderId: 'rider-1',
        locationFresh: false,
        rider: mumbai,
        restaurant: mumbai,
        customer: mumbai,
        config,
      }).etaMinutes,
    ).toBeNull();
  });

  it('adds pickup buffer and both legs before pickup', () => {
    const result = computeEta({
      status: 'READY',
      assignedRiderId: 'rider-1',
      locationFresh: true,
      rider: mumbai,
      restaurant: mumbai,
      customer: mumbai,
      config,
      now: new Date('2026-12-24T00:00:00.000Z'),
    });
    expect(result.etaMinutes).toBe(3);
    expect(result.estimatedDeliveryAt).toBe('2026-12-24T00:03:00.000Z');
  });

  it('returns null when the assigned rider location is missing', () => {
    expect(
      computeEta({
        status: 'READY',
        assignedRiderId: 'rider-1',
        locationFresh: true,
        rider: null,
        restaurant: mumbai,
        customer: mumbai,
        config,
      }).etaMinutes,
    ).toBeNull();
  });

  it('uses only rider-to-customer travel after pickup', () => {
    const result = computeEta({
      status: 'PICKED_UP',
      assignedRiderId: 'rider-1',
      locationFresh: true,
      rider: mumbai,
      restaurant: { lat: 19.1, lng: 72.9 },
      customer: mumbai,
      config,
    });
    expect(result.etaMinutes).toBe(0);
  });

  it('treats a one-minute ETA change as material', () => {
    expect(etaChangedMaterially(10, 10)).toBe(false);
    expect(etaChangedMaterially(10, 11)).toBe(true);
    expect(etaChangedMaterially(10, null)).toBe(true);
  });
});
