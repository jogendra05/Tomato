import type { OpsAttentionReason, Prisma } from '@prisma/client';
import { getLogger } from '../../shared/observability/logger.js';
import { insertOrderEvent, insertOutboxEvent } from './outbox.js';

const EVENT_TYPES = {
  RESTAURANT_TIMEOUT: 'order.acceptance_expired',
  DISPATCH_EXHAUSTED: 'dispatch.exhausted',
} as const satisfies Record<OpsAttentionReason, string>;

const DELAY_REASONS = {
  RESTAURANT_TIMEOUT: 'RESTAURANT_PREPARATION',
  DISPATCH_EXHAUSTED: 'RIDER_ASSIGNMENT',
} as const;

/**
 * Hands an order over to operations: marks it, records why, and tells tracking. The order keeps
 * its status. The caller holds the order lock and sends the alert after the commit.
 */
export async function markForAttention(
  tx: Prisma.TransactionClient,
  orderId: string,
  reason: OpsAttentionReason,
  options: { data: Prisma.OrderUpdateManyMutationInput; details: Record<string, unknown> },
): Promise<void> {
  await tx.order.updateMany({
    where: { id: orderId },
    data: { ...options.data, opsAttentionReason: reason, opsAttentionAt: new Date() },
  });
  await insertOrderEvent(tx, {
    orderId,
    eventType: EVENT_TYPES[reason],
    payload: options.details,
  });
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: EVENT_TYPES[reason],
    payload: { order_id: orderId, ...options.details },
  });
  await tx.delayAssessment.create({
    data: {
      orderId,
      reasonCode: DELAY_REASONS[reason],
      evidence: [`ops_attention=${reason}`],
      confidence: 1,
    },
  });
}

/** `alert: true` is the field to match in log monitoring. */
export function alertOperations(orderId: string, reason: OpsAttentionReason): void {
  getLogger().error(
    { alert: true, order_id: orderId, reason },
    'Paid order needs an operator; redrive it with order:redrive or cancel it',
  );
}
