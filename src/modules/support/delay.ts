import type { DelayReasonCode, OrderStatus, PaymentStatus } from '@prisma/client';

export type DelayThresholds = {
  paymentWaitSeconds: number;
  prepMinutes: number;
  dispatchWaitSeconds: number;
  riderOfflineSeconds: number;
  travelToleranceMinutes: number;
  pickupBufferMinutes: number;
};

export type DelayClassificationInput = {
  status: OrderStatus;
  paymentStatus: PaymentStatus;
  assignedRiderId: string | null;
  createdAt: Date;
  /** When a paid order must have been accepted. Null for orders paid before deadlines existed. */
  acceptDeadlineAt: Date | null;
  acceptedAt: Date | null;
  readyAt: Date | null;
  /** When the current rider accepted the order. */
  assignedAt: Date | null;
  pickedUpAt: Date | null;
  lastSeenAgeSeconds: number | null;
  locationFresh: boolean;
  /** Rider to restaurant, as estimated when the order was offered to them. */
  pickupTravelMinutes: number | null;
  /** Restaurant to customer. */
  tripMinutes: number;
  /** Remaining time from the rider's current position. */
  etaMinutes: number | null;
  now?: Date;
  thresholds: DelayThresholds;
};

export type DelayClassification = {
  reason_code: DelayReasonCode;
  summary: string;
  evidence: string[];
  confidence: number;
};

const TERMINAL: ReadonlySet<OrderStatus> = new Set(['DELIVERED', 'CANCELLED']);

function minutesSince(from: Date, now: Date): number {
  return Math.max(0, (now.getTime() - from.getTime()) / 60_000);
}

function unknown(summary: string, evidence: string[]): DelayClassification {
  return { reason_code: 'UNKNOWN', summary, evidence, confidence: 0.4 };
}

function notDelayed(summary: string, evidence: string[], confidence = 0.8): DelayClassification {
  return { reason_code: 'NOT_DELAYED', summary, evidence, confidence };
}

function delayed(
  reasonCode: DelayReasonCode,
  summary: string,
  evidence: string[],
): DelayClassification {
  return { reason_code: reasonCode, summary, evidence, confidence: 0.85 };
}

/** Finished stages of an open order that took longer than they should have. */
function lateEarlierStages(input: DelayClassificationInput): string[] {
  const { thresholds, acceptedAt, readyAt, assignedAt, pickedUpAt, pickupTravelMinutes } = input;
  const late: string[] = [];
  const check = (stage: string, from: Date | null, to: Date | null, limit: number): void => {
    if (from && to && minutesSince(from, to) > limit) {
      late.push(`${stage} took ${Math.floor(minutesSince(from, to))} minutes`);
    }
  };
  check('preparation', acceptedAt, readyAt, thresholds.prepMinutes);
  check('finding a rider', readyAt, assignedAt, thresholds.dispatchWaitSeconds / 60);
  if (pickupTravelMinutes !== null) {
    check(
      'the pickup',
      assignedAt,
      pickedUpAt,
      pickupTravelMinutes + thresholds.pickupBufferMinutes + thresholds.travelToleranceMinutes,
    );
  }
  return late;
}

/**
 * Classifies the current stage. When that one is on time but an earlier one was not, the reason code
 * stays NOT_DELAYED, because nothing is late now, and the summary says what was.
 */
export function classifyOrderDelay(input: DelayClassificationInput): DelayClassification {
  const result = classifyCurrentStage(input);
  if (result.reason_code !== 'NOT_DELAYED' || TERMINAL.has(input.status)) {
    return result;
  }
  const late = lateEarlierStages(input);
  return late.length === 0
    ? result
    : {
        ...result,
        summary: `${result.summary} Earlier, ${late.join(' and ')}, longer than planned.`,
        evidence: [...result.evidence, ...late.map((stage) => `earlier_delay=${stage}`)],
      };
}

/**
 * Finds the stage that is late, by comparing how long the current stage has taken with how long it
 * should take. Travel stages use the travel time of this order, never a fixed duration.
 */
function classifyCurrentStage(input: DelayClassificationInput): DelayClassification {
  const { status, thresholds } = input;
  const now = input.now ?? new Date();

  if (TERMINAL.has(status)) {
    return notDelayed(
      status === 'DELIVERED' ? 'The order has been delivered.' : 'The order was cancelled.',
      [`status=${status}`],
      1,
    );
  }

  if (input.paymentStatus !== 'SUCCEEDED') {
    const waited = Math.floor(minutesSince(input.createdAt, now) * 60);
    const evidence = [`payment_status=${input.paymentStatus}`, `waited_seconds=${waited}`];
    return waited >= thresholds.paymentWaitSeconds
      ? delayed(
          'PAYMENT_PENDING',
          'Payment has not succeeded within the configured wait window.',
          evidence,
        )
      : notDelayed('Payment is still within the configured wait window.', evidence);
  }

  if (status === 'PLACED') {
    return classifyAcceptance(input, now);
  }
  if (status === 'ACCEPTED') {
    return classifyPreparation(input, now);
  }
  if (!input.assignedRiderId) {
    return classifyAssignment(input, now);
  }

  if (input.lastSeenAgeSeconds === null) {
    return unknown('A rider is assigned but no location telemetry is available.', [
      'last_seen_age_seconds=null',
    ]);
  }
  if (!input.locationFresh || input.lastSeenAgeSeconds > thresholds.riderOfflineSeconds) {
    return delayed(
      'RIDER_OFFLINE',
      'The assigned rider location is older than the offline threshold.',
      [`last_seen_age_seconds=${input.lastSeenAgeSeconds}`],
    );
  }
  return status === 'READY' ? classifyPickup(input, now) : classifyDelivery(input, now);
}

function classifyAcceptance(input: DelayClassificationInput, now: Date): DelayClassification {
  if (!input.acceptDeadlineAt) {
    return unknown('The order is paid but has no acceptance deadline to compare with.', [
      'accept_deadline_at=null',
    ]);
  }
  const evidence = [
    'waiting_for=restaurant_acceptance',
    `accept_deadline_at=${input.acceptDeadlineAt.toISOString()}`,
  ];
  // Restaurant delays share one code. The evidence tells acceptance and preparation apart.
  return now >= input.acceptDeadlineAt
    ? delayed(
        'RESTAURANT_PREPARATION',
        'The restaurant has not accepted the order in time.',
        evidence,
      )
    : notDelayed('The restaurant still has time to accept the order.', evidence);
}

function classifyPreparation(input: DelayClassificationInput, now: Date): DelayClassification {
  if (!input.acceptedAt) {
    return unknown('The order is accepted but the acceptance timestamp is missing.', [
      'accepted_at=null',
    ]);
  }
  const elapsed = minutesSince(input.acceptedAt, now);
  const evidence = [
    'waiting_for=restaurant_preparation',
    `prep_minutes=${input.thresholds.prepMinutes}`,
    `elapsed_minutes=${Math.floor(elapsed)}`,
  ];
  return elapsed > input.thresholds.prepMinutes
    ? delayed(
        'RESTAURANT_PREPARATION',
        'The restaurant has not marked the order ready within the preparation window.',
        evidence,
      )
    : notDelayed('The restaurant is preparing the order within the expected time.', evidence);
}

function classifyAssignment(input: DelayClassificationInput, now: Date): DelayClassification {
  if (!input.readyAt) {
    return unknown('The order is ready but the ready timestamp is missing.', ['ready_at=null']);
  }
  const waited = Math.floor(minutesSince(input.readyAt, now) * 60);
  const evidence = [`status=${input.status}`, `waited_seconds=${waited}`];
  return waited >= input.thresholds.dispatchWaitSeconds
    ? delayed(
        'RIDER_ASSIGNMENT',
        'The paid ready order still has no assigned rider beyond the dispatch wait window.',
        evidence,
      )
    : notDelayed('The search for a rider is within the expected time.', evidence);
}

function classifyPickup(input: DelayClassificationInput, now: Date): DelayClassification {
  if (!input.assignedAt || input.pickupTravelMinutes === null) {
    return unknown('Pickup timing cannot be classified without assignment time and travel time.', [
      `assigned_at=${input.assignedAt?.toISOString() ?? 'null'}`,
      `pickup_travel_minutes=${input.pickupTravelMinutes}`,
    ]);
  }
  const elapsed = minutesSince(input.assignedAt, now);
  const expected = input.pickupTravelMinutes + input.thresholds.pickupBufferMinutes;
  const evidence = [
    `minutes_since_assignment=${Math.floor(elapsed)}`,
    `expected_pickup_minutes=${Math.ceil(expected)}`,
  ];
  return elapsed > expected + input.thresholds.travelToleranceMinutes
    ? delayed(
        'RIDER_TO_RESTAURANT',
        'The assigned rider has not picked up the order within the expected travel window.',
        evidence,
      )
    : notDelayed('The rider is expected at the restaurant within the planned time.', evidence);
}

function classifyDelivery(input: DelayClassificationInput, now: Date): DelayClassification {
  if (!input.pickedUpAt || input.etaMinutes === null) {
    return unknown('Delivery timing cannot be classified without pickup time and a current ETA.', [
      `picked_up_at=${input.pickedUpAt?.toISOString() ?? 'null'}`,
      `eta_minutes=${input.etaMinutes}`,
    ]);
  }
  const elapsed = minutesSince(input.pickedUpAt, now);
  const evidence = [
    `minutes_since_pickup=${Math.floor(elapsed)}`,
    `eta_minutes=${input.etaMinutes}`,
    `expected_trip_minutes=${Math.ceil(input.tripMinutes)}`,
  ];
  // Where the rider will be on arrival, not only how long they have been under way.
  return elapsed + input.etaMinutes > input.tripMinutes + input.thresholds.travelToleranceMinutes
    ? delayed(
        'DELIVERY_TRAVEL',
        'The order will arrive later than the expected travel time plus the configured tolerance.',
        evidence,
      )
    : notDelayed('The current estimate is within the expected delivery window.', evidence);
}
