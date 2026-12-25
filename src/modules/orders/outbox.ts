import { randomUUID } from 'node:crypto';
import type { Prisma } from '@prisma/client';
import {
  getCurrentCausationId,
  getCurrentCorrelationId,
} from '../../shared/http/request-context.js';

function toJsonValue(value: Record<string, unknown>): Prisma.InputJsonValue {
  return value as Prisma.InputJsonValue;
}

export async function insertOutboxEvent(
  tx: Prisma.TransactionClient,
  options: {
    aggregateId: string;
    eventType: string;
    payload: Record<string, unknown>;
    correlationId?: string;
    causationId?: string;
    availableAt?: Date;
  },
): Promise<void> {
  const eventId = randomUUID();
  const correlationId = options.correlationId ?? getCurrentCorrelationId() ?? eventId;
  await tx.outboxEvent.create({
    data: {
      id: eventId,
      aggregateId: options.aggregateId,
      eventType: options.eventType,
      availableAt: options.availableAt,
      payload: {
        event_id: eventId,
        event_type: options.eventType,
        schema_version: 1,
        occurred_at: new Date().toISOString(),
        aggregate_id: options.aggregateId,
        correlation_id: correlationId,
        causation_id: options.causationId ?? getCurrentCausationId() ?? correlationId,
        payload: toJsonValue(options.payload),
      },
    },
  });
}

/** The caller must hold the order row lock, so the next sequence number cannot be taken twice. */
export async function insertOrderEvent(
  tx: Prisma.TransactionClient,
  options: {
    orderId: string;
    eventType: string;
    payload: Record<string, unknown>;
  },
): Promise<void> {
  await tx.$executeRaw`
    INSERT INTO order_events (id, order_id, sequence, event_type, payload)
    SELECT
      ${randomUUID()}::uuid,
      ${options.orderId}::uuid,
      COALESCE(MAX(sequence), 0) + 1,
      ${options.eventType},
      ${JSON.stringify(options.payload)}::jsonb
    FROM order_events
    WHERE order_id = ${options.orderId}::uuid
  `;
}
