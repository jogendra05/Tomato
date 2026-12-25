import { randomUUID } from 'node:crypto';
import type { Prisma } from '@prisma/client';
import { getCurrentCorrelationId } from '../../shared/http/request-context.js';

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
        causation_id: options.causationId ?? correlationId,
        payload: toJsonValue(options.payload),
      },
    },
  });
}

async function nextOrderEventSequence(
  tx: Prisma.TransactionClient,
  orderId: string,
): Promise<number> {
  const last = await tx.orderEvent.findFirst({
    where: { orderId },
    orderBy: { sequence: 'desc' },
    select: { sequence: true },
  });
  return (last?.sequence ?? 0) + 1;
}

export async function insertOrderEvent(
  tx: Prisma.TransactionClient,
  options: {
    orderId: string;
    eventType: string;
    payload: Record<string, unknown>;
    /** Set only when the order was created in this transaction, so no earlier event can exist. */
    sequence?: number;
  },
): Promise<void> {
  const sequence = options.sequence ?? (await nextOrderEventSequence(tx, options.orderId));

  await tx.orderEvent.create({
    data: {
      orderId: options.orderId,
      sequence,
      eventType: options.eventType,
      payload: toJsonValue(options.payload),
    },
  });
}
