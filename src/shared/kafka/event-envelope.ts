import { z } from 'zod';

export const eventEnvelopeSchema = z
  .object({
    event_id: z.string().uuid(),
    event_type: z.string().min(1),
    schema_version: z.number().int().positive(),
    occurred_at: z.string().min(1),
    aggregate_id: z.string().uuid(),
    correlation_id: z.string().uuid(),
    causation_id: z.string().uuid(),
    payload: z.record(z.string(), z.unknown()),
  })
  .strict();

export type EventEnvelope = z.infer<typeof eventEnvelopeSchema>;

export function parseEventEnvelope(value: unknown): EventEnvelope {
  if (typeof value === 'object' && value !== null) {
    const record = value as Record<string, unknown>;
    return eventEnvelopeSchema.parse({
      ...record,
      causation_id: record.causation_id ?? record.correlation_id ?? record.event_id,
    });
  }
  return eventEnvelopeSchema.parse(value);
}
