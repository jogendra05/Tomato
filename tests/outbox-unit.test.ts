import { describe, expect, it } from 'vitest';
import { nextOutboxDelayMs, truncateOutboxError } from '../src/infrastructure/outbox/backoff.js';
import { parseEventEnvelope } from '../src/shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';

const envelope = {
  event_id: '11111111-1111-4111-8111-111111111111',
  event_type: 'order.created',
  schema_version: 1,
  occurred_at: '2026-12-23T00:00:00.000Z',
  aggregate_id: '22222222-2222-4222-8222-222222222222',
  correlation_id: '33333333-3333-4333-8333-333333333333',
  causation_id: '44444444-4444-4444-8444-444444444444',
  payload: { order_id: '22222222-2222-4222-8222-222222222222' },
};

describe('outbox unit helpers', () => {
  it('parses a versioned event envelope', () => {
    expect(parseEventEnvelope(envelope)).toEqual(envelope);
  });

  it('fills causation_id from correlation_id when missing', () => {
    const parsed = parseEventEnvelope({
      ...envelope,
      causation_id: undefined,
    });
    expect(parsed.causation_id).toBe(envelope.correlation_id);
  });

  it('rejects an envelope with a non-UUID event_id', () => {
    expect(() => parseEventEnvelope({ ...envelope, event_id: 'not-a-uuid' })).toThrow();
  });

  it('computes bounded exponential backoff with jitter', () => {
    expect(nextOutboxDelayMs(1, () => 0)).toBe(1000);
    expect(nextOutboxDelayMs(2, () => 0)).toBe(2000);
    expect(nextOutboxDelayMs(10, () => 0)).toBe(60_000);
    expect(nextOutboxDelayMs(1, () => 0.5)).toBeGreaterThan(1000);
  });

  it('truncates long outbox errors', () => {
    expect(truncateOutboxError(new Error('abcdef'), 4)).toBe('abcd');
  });

  it('uses the agreed domain and dead-letter topic names', () => {
    expect(DOMAIN_EVENTS_TOPIC).toBe('tomato.domain-events.v1');
    expect(DOMAIN_EVENTS_DLQ_TOPIC).toBe('tomato.domain-events.v1.dlq');
  });
});
