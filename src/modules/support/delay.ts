import type { DelayReasonCode, OrderStatus, PaymentStatus } from '@prisma/client';

export type DelayThresholds = {
  paymentWaitSeconds: number;
  prepMinutes: number;
  dispatchWaitSeconds: number;
  riderOfflineSeconds: number;
  travelToleranceMinutes: number;
};

export type DelayClassificationInput = {
  status: OrderStatus;
  paymentStatus: PaymentStatus;
  assignedRiderId: string | null;
  createdAt: Date;
  acceptedAt: Date | null;
  readyAt: Date | null;
  pickedUpAt: Date | null;
  lastSeenAgeSeconds: number | null;
  locationFresh: boolean;
  riderToRestaurantMinutes: number | null;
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

function elapsedSeconds(from: Date, now: Date): number {
  return Math.max(0, Math.floor((now.getTime() - from.getTime()) / 1000));
}

export function classifyOrderDelay(input: DelayClassificationInput): DelayClassification {
  const now = input.now ?? new Date();

  if (input.status === 'DELIVERED' || input.status === 'CANCELLED') {
    return {
      reason_code: 'NOT_DELAYED',
      summary: 'The order is already in a terminal state.',
      evidence: [`status=${input.status}`],
      confidence: 1,
    };
  }

  if (input.paymentStatus !== 'SUCCEEDED') {
    const waited = elapsedSeconds(input.createdAt, now);
    if (waited >= input.thresholds.paymentWaitSeconds) {
      return {
        reason_code: 'PAYMENT_PENDING',
        summary: 'Payment has not succeeded within the configured wait window.',
        evidence: [`payment_status=${input.paymentStatus}`, `waited_seconds=${waited}`],
        confidence: 0.9,
      };
    }
    return {
      reason_code: 'NOT_DELAYED',
      summary: 'Payment is still within the configured wait window.',
      evidence: [`payment_status=${input.paymentStatus}`, `waited_seconds=${waited}`],
      confidence: 0.7,
    };
  }

  if (input.status === 'ACCEPTED') {
    if (!input.acceptedAt) {
      return {
        reason_code: 'UNKNOWN',
        summary: 'The order is accepted but the acceptance timestamp is missing.',
        evidence: ['accepted_at=null'],
        confidence: 0.4,
      };
    }
    const waitedMinutes = elapsedSeconds(input.acceptedAt, now) / 60;
    if (waitedMinutes > input.thresholds.prepMinutes) {
      return {
        reason_code: 'RESTAURANT_PREPARATION',
        summary: 'The restaurant has not marked the order ready within the preparation window.',
        evidence: [
          `status=${input.status}`,
          `prep_minutes=${input.thresholds.prepMinutes}`,
          `elapsed_minutes=${Math.floor(waitedMinutes)}`,
        ],
        confidence: 0.85,
      };
    }
  }

  if (input.status === 'READY' && !input.assignedRiderId) {
    if (!input.readyAt) {
      return {
        reason_code: 'UNKNOWN',
        summary: 'The order is ready but the ready timestamp is missing.',
        evidence: ['ready_at=null'],
        confidence: 0.4,
      };
    }
    const waited = elapsedSeconds(input.readyAt, now);
    if (waited >= input.thresholds.dispatchWaitSeconds) {
      return {
        reason_code: 'RIDER_ASSIGNMENT',
        summary:
          'The paid ready order still has no assigned rider beyond the dispatch wait window.',
        evidence: [`status=${input.status}`, `waited_seconds=${waited}`],
        confidence: 0.85,
      };
    }
  }

  if (input.assignedRiderId) {
    if (input.lastSeenAgeSeconds === null) {
      return {
        reason_code: 'UNKNOWN',
        summary: 'A rider is assigned but no location telemetry is available.',
        evidence: [`assigned_rider_id=${input.assignedRiderId}`, 'last_seen_age_seconds=null'],
        confidence: 0.5,
      };
    }
    if (!input.locationFresh || input.lastSeenAgeSeconds > input.thresholds.riderOfflineSeconds) {
      return {
        reason_code: 'RIDER_OFFLINE',
        summary: 'The assigned rider location is older than the offline threshold.',
        evidence: [
          `assigned_rider_id=${input.assignedRiderId}`,
          `last_seen_age_seconds=${input.lastSeenAgeSeconds}`,
        ],
        confidence: 0.9,
      };
    }
  }

  if (input.status === 'READY' && input.assignedRiderId) {
    if (!input.readyAt || input.riderToRestaurantMinutes === null) {
      return {
        reason_code: 'UNKNOWN',
        summary:
          'Pickup timing cannot be classified without ready time and rider travel telemetry.',
        evidence: [
          `ready_at=${input.readyAt ? input.readyAt.toISOString() : 'null'}`,
          `rider_to_restaurant_minutes=${input.riderToRestaurantMinutes}`,
        ],
        confidence: 0.45,
      };
    }
    const elapsedMinutes = elapsedSeconds(input.readyAt, now) / 60;
    if (elapsedMinutes > input.riderToRestaurantMinutes + input.thresholds.travelToleranceMinutes) {
      return {
        reason_code: 'RIDER_TO_RESTAURANT',
        summary:
          'The assigned rider has not picked up the order within the expected travel window.',
        evidence: [
          `elapsed_minutes=${Math.floor(elapsedMinutes)}`,
          `rider_to_restaurant_minutes=${input.riderToRestaurantMinutes}`,
        ],
        confidence: 0.8,
      };
    }
  }

  if (input.status === 'PICKED_UP') {
    if (!input.pickedUpAt || input.etaMinutes === null) {
      return {
        reason_code: 'UNKNOWN',
        summary: 'Delivery timing cannot be classified without pickup time and a current ETA.',
        evidence: [
          `picked_up_at=${input.pickedUpAt ? input.pickedUpAt.toISOString() : 'null'}`,
          `eta_minutes=${input.etaMinutes}`,
        ],
        confidence: 0.45,
      };
    }
    const elapsedMinutes = elapsedSeconds(input.pickedUpAt, now) / 60;
    if (elapsedMinutes > input.etaMinutes + input.thresholds.travelToleranceMinutes) {
      return {
        reason_code: 'DELIVERY_TRAVEL',
        summary: 'Delivery is later than the current ETA plus the configured tolerance.',
        evidence: [
          `elapsed_minutes=${Math.floor(elapsedMinutes)}`,
          `eta_minutes=${input.etaMinutes}`,
        ],
        confidence: 0.8,
      };
    }
  }

  if (input.status === 'PLACED' && !input.createdAt) {
    return {
      reason_code: 'UNKNOWN',
      summary: 'The order is missing timestamps needed for classification.',
      evidence: ['created_at=null'],
      confidence: 0.3,
    };
  }

  return {
    reason_code: 'NOT_DELAYED',
    summary: 'The current estimate is within the expected delivery window.',
    evidence: [`status=${input.status}`],
    confidence: 0.75,
  };
}
