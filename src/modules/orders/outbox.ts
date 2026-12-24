import { randomUUID } from 'node:crypto';
import type { Prisma } from '@prisma/client';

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
  const correlationId = options.correlationId ?? eventId;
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

export async function insertOrderEvent(
  tx: Prisma.TransactionClient,
  options: {
    orderId: string;
    eventType: string;
    payload: Record<string, unknown>;
  },
): Promise<void> {
  const last = await tx.orderEvent.findFirst({
    where: { orderId: options.orderId },
    orderBy: { sequence: 'desc' },
    select: { sequence: true },
  });

  await tx.orderEvent.create({
    data: {
      orderId: options.orderId,
      sequence: (last?.sequence ?? 0) + 1,
      eventType: options.eventType,
      payload: toJsonValue(options.payload),
    },
  });
}
