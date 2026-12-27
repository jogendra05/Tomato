import { describe, expect, it } from 'vitest';
import {
  buildDeterministicAnswer,
  detectSupportIntent,
  renderModelAnswer,
} from '../src/modules/support/answer.js';
import { askSchema, delaysQuerySchema } from '../src/modules/support/support.routes.js';
import type { SupportReport } from '../src/modules/support/tools.js';

function report(facts: Partial<SupportReport['facts']> = {}, needsOperator = false): SupportReport {
  return {
    facts: {
      status: 'READY',
      payment_status: 'SUCCEEDED',
      assigned_rider_id: null,
      rider_location: null,
      last_seen_age_seconds: null,
      location_fresh: false,
      eta_minutes: null,
      ...facts,
    },
    delay: {
      reason_code: 'NOT_DELAYED',
      summary: 'The search for a rider is within the expected time.',
      evidence: ['status=READY'],
      confidence: 0.8,
    },
    needsOperator,
  };
}

describe('fixed support answers', () => {
  it('states the status and says what is not known', () => {
    const answer = buildDeterministicAnswer('Where is my order?', report());
    expect(answer).toContain('Your order is READY.');
    expect(answer).toContain('unavailable or stale');
    expect(answer).toContain('no current estimated delivery time');
  });

  it('marks an old location as stale and shows its age', () => {
    const answer = buildDeterministicAnswer(
      'Where is my order?',
      report({ assigned_rider_id: 'rider-1', last_seen_age_seconds: 95 }),
    );
    expect(answer).toContain('stale: it was received 95 seconds ago');
  });

  it.each(['DELIVERED', 'CANCELLED'])('says only the final status of a %s order', (status) => {
    for (const question of ['Where is my order?', 'Why is it late?']) {
      expect(buildDeterministicAnswer(question, report({ status }))).toBe(
        `Your order is ${status}.`,
      );
    }
  });

  it('says when an operator has to step in', () => {
    expect(buildDeterministicAnswer('Where?', report({}, true))).toContain('needs help');
  });
});

describe('support questions', () => {
  it.each([
    ['Where is my latest order?', 'where'],
    ['Where is my chocolate?', 'where'],
    ['Is it late?', 'late'],
    ['Has it been delayed', 'late'],
    ['WHY so long?', 'late'],
  ])('reads %j as %s', (question, intent) => {
    expect(detectSupportIntent(question)).toBe(intent);
  });

  it.each(['a\0b', 'a\ud800b'])('refuses unsupported characters in %j', (question) => {
    const order_id = '7a0f3c1e-6d0b-4b53-9a53-0d6a3c1f2b11';
    expect(askSchema.safeParse({ order_id, question }).success).toBe(false);
    expect(askSchema.safeParse({ order_id, question: 'Where? 🍅' }).success).toBe(true);
  });

  it('takes delay filters with a time zone offset', () => {
    const { from } = delaysQuerySchema.parse({ from: '2026-01-01T05:30:00+05:30' });
    expect(new Date(from!).toISOString()).toBe('2026-01-01T00:00:00.000Z');
    expect(delaysQuerySchema.safeParse({ from: '2026-01-01T05:30:00' }).success).toBe(false);
  });
});

describe('model answers', () => {
  it('puts server sentences in place of the placeholders', () => {
    expect(
      renderModelAnswer(
        'We are sorry about the wait! {STATUS} {ETA}. Thank you',
        report({ eta_minutes: 7 }),
      ),
    ).toBe(
      'We are sorry about the wait. Your order is READY. The current estimated delivery time is 7 minutes. Thank you.',
    );
  });

  it.each([
    'Your order is READY.',
    'Your order is DELIVERED.',
    '{STATUS} It was delivered.',
    '{STATUS} It arrives in 18 minutes.',
    '{STATUS} It arrives in eighteen minutes.',
    '{STATUS} The rider is at 1.23, 4.56.',
    '{STATUS} The rider is around the corner.',
    '{STATUS} The restaurant forgot your food.',
    '{STATUS} You will get a refund.',
    '{STATUS} Your rider is Anna.',
    '{STATUS} Your order is on its way.',
    '{STATUS} \u0414\u043e\u0441\u0442\u0430\u0432\u043b\u0435\u043d\u043e',
    '{STATUS} What you are waiting for is here.',
    '{STATUS} We are reaching you.',
    'Is it here? {STATUS}',
    '{STATUS} {REFUND}',
    '{STATUS} {toString}',
    '{status}',
    'Hello, thank you for the question.',
    '',
  ])('refuses %j', (text) => {
    expect(renderModelAnswer(text, report())).toBeNull();
  });
});
