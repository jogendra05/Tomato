import { ZodError } from 'zod';
import { parseEventEnvelope, type EventEnvelope } from './event-envelope.js';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

/** The message can never be processed, so trying it again is pointless. */
export class InvalidMessageError extends Error {
  public constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'InvalidMessageError';
  }
}

/** Reads one message of the domain event topic. Throws `InvalidMessageError` if it is malformed. */
export function parseDomainEvent(value: string): { envelope: EventEnvelope; orderId: string } {
  let envelope: EventEnvelope;
  try {
    envelope = parseEventEnvelope(JSON.parse(value) as unknown);
  } catch (error: unknown) {
    // Field names only. The parser's own text could repeat parts of the message.
    const detail =
      error instanceof ZodError
        ? `invalid fields ${[...new Set(error.issues.map((issue) => issue.path.join('.') || 'envelope'))].join(', ')}`
        : 'not valid JSON';
    throw new InvalidMessageError(`Malformed domain event: ${detail}`);
  }
  const orderId = envelope.payload.order_id;
  return {
    envelope,
    orderId:
      typeof orderId === 'string' && UUID_PATTERN.test(orderId) ? orderId : envelope.aggregate_id,
  };
}
