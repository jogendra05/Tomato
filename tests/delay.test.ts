import { describe, expect, it } from 'vitest';
import { classifyOrderDelay, type DelayClassificationInput } from '../src/modules/support/delay.js';

const thresholds = {
  paymentWaitSeconds: 300,
  prepMinutes: 15,
  dispatchWaitSeconds: 180,
  riderOfflineSeconds: 60,
  travelToleranceMinutes: 5,
};

const now = new Date('2026-12-24T12:00:00.000Z');

function base(overrides: Partial<DelayClassificationInput> = {}): DelayClassificationInput {
  return {
    status: 'PLACED',
    paymentStatus: 'SUCCEEDED',
    assignedRiderId: null,
    createdAt: new Date('2026-12-24T11:59:00.000Z'),
    acceptedAt: null,
    readyAt: null,
    pickedUpAt: null,
    lastSeenAgeSeconds: null,
    locationFresh: false,
    riderToRestaurantMinutes: null,
    etaMinutes: null,
    now,
    thresholds,
    ...overrides,
  };
}

describe('delay classifier', () => {
  it('classifies unpaid orders beyond the payment wait as PAYMENT_PENDING', () => {
    expect(
      classifyOrderDelay(
        base({
          paymentStatus: 'PENDING',
          createdAt: new Date('2026-12-24T11:50:00.000Z'),
        }),
      ).reason_code,
    ).toBe('PAYMENT_PENDING');
  });

  it('classifies long restaurant preparation as RESTAURANT_PREPARATION', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'ACCEPTED',
          acceptedAt: new Date('2026-12-24T11:40:00.000Z'),
        }),
      ).reason_code,
    ).toBe('RESTAURANT_PREPARATION');
  });

  it('classifies unassigned ready orders as RIDER_ASSIGNMENT', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'READY',
          readyAt: new Date('2026-12-24T11:50:00.000Z'),
        }),
      ).reason_code,
    ).toBe('RIDER_ASSIGNMENT');
  });

  it('classifies stale assigned riders as RIDER_OFFLINE', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'READY',
          assignedRiderId: 'rider-1',
          readyAt: new Date('2026-12-24T11:59:00.000Z'),
          lastSeenAgeSeconds: 61,
          locationFresh: false,
          riderToRestaurantMinutes: 4,
        }),
      ).reason_code,
    ).toBe('RIDER_OFFLINE');
  });

  it('classifies late pickup travel as RIDER_TO_RESTAURANT', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'READY',
          assignedRiderId: 'rider-1',
          readyAt: new Date('2026-12-24T11:40:00.000Z'),
          lastSeenAgeSeconds: 5,
          locationFresh: true,
          riderToRestaurantMinutes: 4,
        }),
      ).reason_code,
    ).toBe('RIDER_TO_RESTAURANT');
  });

  it('classifies late delivery travel as DELIVERY_TRAVEL', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'PICKED_UP',
          assignedRiderId: 'rider-1',
          pickedUpAt: new Date('2026-12-24T11:40:00.000Z'),
          lastSeenAgeSeconds: 5,
          locationFresh: true,
          etaMinutes: 3,
        }),
      ).reason_code,
    ).toBe('DELIVERY_TRAVEL');
  });

  it('classifies in-window orders as NOT_DELAYED', () => {
    expect(classifyOrderDelay(base()).reason_code).toBe('NOT_DELAYED');
  });

  it('classifies missing telemetry as UNKNOWN', () => {
    expect(
      classifyOrderDelay(
        base({
          status: 'READY',
          assignedRiderId: 'rider-1',
          readyAt: new Date('2026-12-24T11:59:00.000Z'),
        }),
      ).reason_code,
    ).toBe('UNKNOWN');
  });
});
