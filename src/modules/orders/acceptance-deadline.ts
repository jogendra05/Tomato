import type { Prisma, PrismaClient } from '@prisma/client';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { getLogger } from '../../shared/observability/logger.js';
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

const REPAIR_LIMIT = 100;

/**
 * Finds paid orders whose deadline check was lost, or that never got a deadline because they were
 * paid before deadlines existed. The first go to operations, the others get the full time from now.
 */
export async function repairAcceptanceDeadlines(
  prisma: PrismaClient,
  timeoutSeconds: number,
): Promise<{ expired: number; started: number }> {
  const orders = await prisma.$queryRaw<Array<{ id: string; has_deadline: boolean }>>`
    SELECT id, accept_deadline_at IS NOT NULL AS has_deadline FROM orders
    WHERE status = 'PLACED' AND payment_status = 'SUCCEEDED' AND ops_attention_reason IS NULL
      AND (accept_deadline_at IS NULL OR accept_deadline_at <= NOW())
    ORDER BY created_at
    LIMIT ${REPAIR_LIMIT}
  `;
  const result = { expired: 0, started: 0 };
  for (const { id, has_deadline: hasDeadline } of orders) {
    try {
      if (hasDeadline) {
        result.expired += Number(await expireAcceptance(prisma, id));
      } else {
        result.started += Number(await startMissingDeadline(prisma, id, timeoutSeconds));
      }
    } catch (error: unknown) {
      getLogger().error({ err: error, order_id: id }, 'Acceptance deadline repair failed');
    }
  }
  return result;
}

async function startMissingDeadline(
  prisma: PrismaClient,
  orderId: string,
  timeoutSeconds: number,
): Promise<boolean> {
  return await withTransactionRetry('order.start_deadline', () =>
    prisma.$transaction(async (tx) => {
      const waiting = await tx.$queryRaw<unknown[]>`
        SELECT 1 FROM orders
        WHERE id = ${orderId}::uuid AND status = 'PLACED' AND accept_deadline_at IS NULL
        FOR UPDATE
      `;
      if (waiting.length === 0) {
        return false;
      }
      const acceptDeadlineAt = await startAcceptanceDeadline(tx, orderId, timeoutSeconds);
      await tx.order.update({ where: { id: orderId }, data: { acceptDeadlineAt } });
      return true;
    }, DISPATCH_TRANSACTION_OPTIONS),
  );
}
