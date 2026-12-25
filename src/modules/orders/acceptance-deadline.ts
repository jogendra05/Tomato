import type { Prisma, PrismaClient } from '@prisma/client';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { alertOperations, markForAttention } from './attention.js';
import { insertOutboxEvent } from './outbox.js';

export const ACCEPTANCE_DEADLINE_EVENT = 'order.acceptance_deadline';

/**
 * Starts the restaurant's time to accept a paid order. The deadline is stored on the order, and a
 * delayed outbox event asks for a check when it passes, so both survive any restart. The caller
 * holds the order lock.
 */
export async function startAcceptanceDeadline(
  tx: Prisma.TransactionClient,
  orderId: string,
  timeoutSeconds: number,
): Promise<Date> {
  const deadline = new Date(Date.now() + timeoutSeconds * 1000);
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: ACCEPTANCE_DEADLINE_EVENT,
    payload: { order_id: orderId },
    availableAt: deadline,
  });
  return deadline;
}

/**
 * Hands a paid order to operations when its restaurant did not accept in time. The order stays
 * PLACED with its payment and history. Does nothing if it was accepted, cancelled, already handled
 * or given a new deadline, so repeating the event is safe.
 */
export async function expireAcceptance(prisma: PrismaClient, orderId: string): Promise<boolean> {
  const expired = await withTransactionRetry('order.acceptance_deadline', () =>
    prisma.$transaction(async (tx) => {
      const due = await tx.$queryRaw<Array<{ accept_deadline_at: Date }>>`
        SELECT accept_deadline_at FROM orders
        WHERE id = ${orderId}::uuid AND status = 'PLACED' AND payment_status = 'SUCCEEDED'
          AND accept_deadline_at <= clock_timestamp() AND ops_attention_reason IS NULL
        FOR UPDATE
      `;
      const order = due[0];
      if (!order) {
        return false;
      }
      await markForAttention(tx, orderId, 'RESTAURANT_TIMEOUT', {
        data: { refundRequired: true },
        details: { accept_deadline_at: order.accept_deadline_at.toISOString() },
      });
      return true;
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
  if (expired) {
    alertOperations(orderId, 'RESTAURANT_TIMEOUT');
  }
  return expired;
}
