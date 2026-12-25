import type { OpsAttentionReason, PrismaClient } from '@prisma/client';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { startAcceptanceDeadline } from './acceptance-deadline.js';
import { insertOrderEvent, insertOutboxEvent } from './outbox.js';

export type OrderRedriveResult =
  | 'DISPATCH_QUEUED'
  | 'ACCEPTANCE_REOPENED'
  | 'NOT_FOUND'
  /** Accepted, assigned, finished or already queued, so there is nothing to start again. */
  | 'NOTHING_TO_DO';

/**
 * Starts an order again after operations looked at it: a new round of dispatch for an EXHAUSTED
 * or stranded order, or a new acceptance deadline for a paid order the restaurant missed.
 * Safe to repeat, because the first call changes the state the second one checks.
 */
export async function redriveOrder(
  prisma: PrismaClient,
  options: {
    orderId: string;
    acceptTimeoutSeconds: number;
    strandedAfterSeconds: number;
    dryRun: boolean;
  },
): Promise<OrderRedriveResult> {
  const { orderId, dryRun } = options;
  return await prisma.$transaction(async (tx) => {
    const rows = await tx.$queryRaw<Array<{ kind: 'DISPATCH' | 'ACCEPTANCE' | null }>>`
      SELECT CASE
        WHEN o.status = 'PLACED' AND o.ops_attention_reason = 'RESTAURANT_TIMEOUT' THEN 'ACCEPTANCE'
        WHEN o.status = 'READY' AND o.payment_status = 'SUCCEEDED' AND o.assigned_rider_id IS NULL
          AND NOT EXISTS (
            SELECT 1 FROM offers f
            WHERE f.order_id = o.id AND f.status IN ('PENDING', 'ACCEPTED')
          )
          -- Anything else is still being dispatched, and a second event would use up its retries.
          AND (
            o.dispatch_status = 'EXHAUSTED'
            OR (
              o.updated_at < NOW() - (${options.strandedAfterSeconds} * INTERVAL '1 second')
              AND NOT EXISTS (
                SELECT 1 FROM outbox_events e
                WHERE e.aggregate_id = o.id AND e.event_type = 'dispatch.requested'
                  AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
              )
            )
          ) THEN 'DISPATCH'
      END AS kind
      FROM orders o
      WHERE o.id = ${orderId}::uuid
      FOR UPDATE OF o
    `;
    const order = rows[0];
    if (!order) {
      return 'NOT_FOUND';
    }
    if (order.kind === 'DISPATCH') {
      if (!dryRun) {
        await tx.order.update({
          where: { id: orderId },
          data: {
            dispatchStatus: 'QUEUED',
            dispatchAttemptCount: 0,
            dispatchRound: { increment: 1 },
            nextDispatchAt: null,
            opsAttentionReason: null,
            opsAttentionAt: null,
          },
        });
        await insertOrderEvent(tx, { orderId, eventType: 'dispatch.redriven', payload: {} });
        await insertOutboxEvent(tx, {
          aggregateId: orderId,
          eventType: 'dispatch.requested',
          payload: { order_id: orderId },
        });
      }
      return 'DISPATCH_QUEUED';
    }
    if (order.kind === 'ACCEPTANCE') {
      if (!dryRun) {
        const deadline = await startAcceptanceDeadline(tx, orderId, options.acceptTimeoutSeconds);
        await tx.order.update({
          where: { id: orderId },
          data: {
            acceptDeadlineAt: deadline,
            refundRequired: false,
            opsAttentionReason: null,
            opsAttentionAt: null,
          },
        });
        await insertOrderEvent(tx, {
          orderId,
          eventType: 'order.acceptance_reopened',
          payload: { accept_deadline_at: deadline.toISOString() },
        });
      }
      return 'ACCEPTANCE_REOPENED';
    }
    return 'NOTHING_TO_DO';
  }, DISPATCH_TRANSACTION_OPTIONS);
}

export type WaitingOrder = {
  order_id: string;
  reason: OpsAttentionReason | 'STRANDED';
  since: Date;
};

/**
 * Orders an operator must look at, oldest first. STRANDED means a READY order that nothing will
 * dispatch any more, for example because its event was moved to the dead-letter topic.
 */
export async function listOrdersNeedingAttention(
  prisma: PrismaClient,
  options: { limit: number; strandedAfterSeconds: number },
): Promise<WaitingOrder[]> {
  return await prisma.$queryRaw<WaitingOrder[]>`
    SELECT order_id, reason, since FROM (
      SELECT id AS order_id, ops_attention_reason::text AS reason, ops_attention_at AS since
      FROM orders
      WHERE ops_attention_at IS NOT NULL
      UNION ALL
      SELECT o.id, 'STRANDED', o.updated_at
      FROM orders o
      WHERE o.status = 'READY' AND o.payment_status = 'SUCCEEDED'
        AND o.dispatch_status IN ('QUEUED', 'WAITING_FOR_RIDER')
        AND o.assigned_rider_id IS NULL
        AND o.updated_at < NOW() - (${options.strandedAfterSeconds} * INTERVAL '1 second')
        AND NOT EXISTS (
          SELECT 1 FROM offers f
          WHERE f.order_id = o.id AND f.status IN ('PENDING', 'ACCEPTED')
        )
        AND NOT EXISTS (
          SELECT 1 FROM outbox_events e
          WHERE e.aggregate_id = o.id AND e.event_type = 'dispatch.requested'
            AND e.published_at IS NULL AND e.dead_lettered_at IS NULL
        )
    ) waiting
    ORDER BY since
    LIMIT ${options.limit}
  `;
}
