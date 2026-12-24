import { describe, expect, it } from 'vitest';
import { answerInventsFacts, buildDeterministicAnswer } from '../src/modules/support/fallback.js';
import type { SupportFacts } from '../src/modules/support/tools.js';

const facts: SupportFacts = {
  status: 'PLACED',
  payment_status: 'PENDING',
  assigned_rider_id: null,
  rider_location: null,
  last_seen_age_seconds: null,
  location_fresh: false,
  eta_minutes: null,
};

describe('support fallback', () => {
  it('builds a deterministic where-is-my-order answer from tool facts', () => {
    const answer = buildDeterministicAnswer({
      question: 'Where is my order?',
      facts,
      delay: {
        reason_code: 'NOT_DELAYED',
        summary: 'The current estimate is within the expected delivery window.',
        evidence: ['status=PLACED'],
        confidence: 0.75,
      },
    });
    expect(answer).toContain('PLACED');
    expect(answer.toLowerCase()).toContain('stale');
  });

  it('detects invented order status in a model answer', () => {
    expect(answerInventsFacts('Your order is DELIVERED.', facts)).toBe(true);
    expect(answerInventsFacts('Your order is PLACED.', facts)).toBe(false);
  });

  it('detects invented live location and ETA when telemetry is missing', () => {
    expect(
      answerInventsFacts('The rider is live at lat 1.23 lng 4.56 and arriving now.', facts),
    ).toBe(true);
    expect(answerInventsFacts('The current estimated delivery time is 18 minutes.', facts)).toBe(
      true,
    );
    expect(answerInventsFacts('Your order is PLACED.', facts)).toBe(false);
  });

  it('detects invented coordinates even when telemetry is fresh', () => {
    const freshFacts: SupportFacts = {
      ...facts,
      status: 'READY',
      assigned_rider_id: 'rider-1',
      rider_location: { lat: 19.2, lng: 73.1, received_at: '2026-12-24T00:00:00.000Z' },
      last_seen_age_seconds: 2,
      location_fresh: true,
      eta_minutes: 3,
    };
    expect(answerInventsFacts('Your order is READY. The rider is at 1.23, 4.56.', freshFacts)).toBe(
      true,
    );
    expect(answerInventsFacts('Your order is READY. The rider is at 19.2, 73.1.', freshFacts)).toBe(
      false,
    );
  });
});
