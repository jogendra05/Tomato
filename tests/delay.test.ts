import { describe, expect, it } from 'vitest';
import { classifyOrderDelay, type DelayClassificationInput } from '../src/modules/support/delay.js';

const thresholds = {
  paymentWaitSeconds: 300,
  prepMinutes: 15,
  dispatchWaitSeconds: 180,
  riderOfflineSeconds: 60,
  travelToleranceMinutes: 5,
  pickupBufferMinutes: 3,
};

const now = new Date('2026-12-24T12:00:00.000Z');

function base(overrides: Partial<DelayClassificationInput> = {}): DelayClassificationInput {
  return {
    status: 'PLACED',
    paymentStatus: 'SUCCEEDED',
    assignedRiderId: null,
    createdAt: new Date('2026-12-24T11:59:00.000Z'),
    acceptDeadlineAt: new Date('2026-12-24T12:04:00.000Z'),
    acceptedAt: null,
    readyAt: null,
    assignedAt: null,
    pickedUpAt: null,
    lastSeenAgeSeconds: null,
    locationFresh: false,
    pickupTravelMinutes: null,
    tripMinutes: 10,
    etaMinutes: null,
    now,
    thresholds,
    ...overrides,
  };
}

describe('an earlier stage that was late', () => {
  const minutesAgo = (minutes: number): Date => new Date(now.getTime() - minutes * 60_000);
  const underway = {
    status: 'PICKED_UP',
    assignedRiderId: 'rider-1',
    createdAt: minutesAgo(80),
    acceptedAt: minutesAgo(75),
    readyAt: minutesAgo(11),
    assignedAt: minutesAgo(10),
    pickedUpAt: minutesAgo(2),
    pickupTravelMinutes: 5,
    lastSeenAgeSeconds: 3,
    locationFresh: true,
    etaMinutes: 8,
  } as const;

  it('is named while the current stage is on time', () => {
    const result = classifyOrderDelay(base(underway));
    expect(result.reason_code).toBe('NOT_DELAYED');
    expect(result.summary).toContain('Earlier, preparation took 64 minutes, longer than planned.');
    expect(result.evidence).toContain('earlier_delay=preparation took 64 minutes');
  });

  it('is not mentioned when every stage was on time, or the order is over', () => {
    const onTime = classifyOrderDelay(base({ ...underway, acceptedAt: minutesAgo(20) }));
    expect(onTime.summary).not.toContain('Earlier');
    expect(classifyOrderDelay(base({ ...underway, status: 'DELIVERED' })).summary).toBe(
      'The order has been delivered.',
    );
  });

  it('does not hide a stage that is late now', () => {
    expect(classifyOrderDelay(base({ ...underway, etaMinutes: 40 })).reason_code).toBe(
      'DELIVERY_TRAVEL',
    );
  });
});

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
          pickupTravelMinutes: 4,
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
          assignedAt: new Date('2026-12-24T11:41:00.000Z'),
          lastSeenAgeSeconds: 5,
          locationFresh: true,
          pickupTravelMinutes: 4,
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

  it('judges a long trip by its own travel time, not by a fixed limit', () => {
    const longTrip = base({
      status: 'PICKED_UP',
      assignedRiderId: 'rider-1',
      pickedUpAt: new Date('2026-12-24T11:35:00.000Z'),
      lastSeenAgeSeconds: 5,
      locationFresh: true,
      etaMinutes: 15,
      tripMinutes: 40,
    });
    expect(classifyOrderDelay(longTrip).reason_code).toBe('NOT_DELAYED');
    // The same elapsed time, but the rider is now much farther from the customer.
    expect(classifyOrderDelay({ ...longTrip, etaMinutes: 21 }).reason_code).toBe('DELIVERY_TRAVEL');
  });

  it('measures the pickup from the assignment, not from READY', () => {
    const input = base({
      status: 'READY',
      assignedRiderId: 'rider-1',
      readyAt: new Date('2026-12-24T11:00:00.000Z'),
      assignedAt: new Date('2026-12-24T11:58:00.000Z'),
      pickupTravelMinutes: 4,
      lastSeenAgeSeconds: 5,
      locationFresh: true,
    });
    expect(classifyOrderDelay(input).reason_code).toBe('NOT_DELAYED');
    expect(classifyOrderDelay({ ...input, pickupTravelMinutes: null }).reason_code).toBe('UNKNOWN');
    expect(classifyOrderDelay({ ...input, assignedAt: null }).reason_code).toBe('UNKNOWN');
  });

  it('reports a restaurant that missed the acceptance deadline', () => {
    const late = classifyOrderDelay(base({ acceptDeadlineAt: now }));
    expect(late.reason_code).toBe('RESTAURANT_PREPARATION');
    expect(late.evidence).toContain('waiting_for=restaurant_acceptance');
    expect(classifyOrderDelay(base({ acceptDeadlineAt: null })).reason_code).toBe('UNKNOWN');
  });

  it.each([
    ['ACCEPTED', {}],
    ['READY', {}],
    ['PICKED_UP', { assignedRiderId: 'rider-1', lastSeenAgeSeconds: 5, locationFresh: true }],
  ] as const)('does not guess when %s has no timestamp', (status, extra) => {
    expect(classifyOrderDelay(base({ status, ...extra })).reason_code).toBe('UNKNOWN');
  });

  it.each(['DELIVERED', 'CANCELLED'] as const)('never reports a %s order as delayed', (status) => {
    const old = new Date('2026-12-24T01:00:00.000Z');
    const result = classifyOrderDelay(
      base({ status, createdAt: old, acceptedAt: old, readyAt: old, paymentStatus: 'PENDING' }),
    );
    expect(result.reason_code).toBe('NOT_DELAYED');
  });
});
