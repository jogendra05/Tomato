import { Prisma, type PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';

/** Rows deleted in one statement, which is also one short transaction. */
const BATCH_SIZE = 500;

export type RetentionPolicy = {
  outboxHours: number;
  inboxHours: number;
  assessmentDays: number;
};

export type RetentionResult = {
  outbox_events: number;
  consumer_inbox: number;
  delay_assessments: number;
};

export function retentionPolicyFromEnv(env: Env): RetentionPolicy {
  return {
    outboxHours: env.OUTBOX_RETENTION_HOURS,
    // Kafka or a redrive can deliver an event again while its outbox row or Kafka record exists.
    // The inbox must recognise it until both are gone.
    inboxHours: env.OUTBOX_RETENTION_HOURS + Math.ceil(env.KAFKA_RETENTION_MS / 3_600_000),
    assessmentDays: env.DELAY_ASSESSMENT_RETENTION_DAYS,
  };
}

function olderThan(column: Prisma.Sql, hours: number): Prisma.Sql {
  return Prisma.sql`${column} < NOW() - (${hours} * INTERVAL '1 hour')`;
}

/**
 * Rows that may go. Only transport records and old assessments: orders, items, payments, payment
 * events, idempotency keys, offers and order events are business history and are never deleted.
 */
function expiredRows(policy: RetentionPolicy): Record<keyof RetentionResult, Prisma.Sql> {
  // Published events of finished orders. Waiting and dead-lettered events always stay.
  const expiredOutbox = Prisma.sql`
      FROM outbox_events t
      WHERE t.published_at IS NOT NULL AND ${olderThan(Prisma.sql`t.published_at`, policy.outboxHours)}
        AND t.dead_lettered_at IS NULL
        AND NOT EXISTS (
          SELECT 1 FROM orders o
          WHERE o.id = t.aggregate_id AND o.status NOT IN ('DELIVERED', 'CANCELLED')
        )`;
  return {
    outbox_events: expiredOutbox,
    // Its event must be gone, or go in the same cleanup, so that a dry run counts it too.
    consumer_inbox: Prisma.sql`
      FROM consumer_inbox t
      WHERE ${olderThan(Prisma.sql`t.processed_at`, policy.inboxHours)}
        AND NOT EXISTS (
          SELECT 1 FROM outbox_events e
          WHERE e.id = t.event_id AND NOT EXISTS (
            SELECT 1 ${expiredOutbox} AND t.id = e.id
          )
        )`,
    delay_assessments: Prisma.sql`
      FROM delay_assessments t
      WHERE ${olderThan(Prisma.sql`t.assessed_at`, policy.assessmentDays * 24)}`,
  };
}

/** Counts what a cleanup would delete now. Changes nothing. */
export async function countExpiredRows(
  prisma: PrismaClient,
  policy: RetentionPolicy,
): Promise<RetentionResult> {
  const expired = expiredRows(policy);
  const count = (table: keyof RetentionResult): Prisma.Sql =>
    Prisma.sql`(SELECT COUNT(*)::int ${expired[table]})`;
  const rows = await prisma.$queryRaw<RetentionResult[]>`
    SELECT ${count('outbox_events')} AS outbox_events, ${count('consumer_inbox')} AS consumer_inbox,
      ${count('delay_assessments')} AS delay_assessments
  `;
  return rows[0] ?? { outbox_events: 0, consumer_inbox: 0, delay_assessments: 0 };
}

/**
 * Deletes expired rows in small batches, each its own transaction, so it can stop anywhere and be
 * repeated. Rows locked by someone else are left for the next run.
 */
export async function deleteExpiredRows(
  prisma: PrismaClient,
  policy: RetentionPolicy,
  options: { maxBatchesPerTable: number },
): Promise<RetentionResult> {
  const deleted: RetentionResult = { outbox_events: 0, consumer_inbox: 0, delay_assessments: 0 };
  const expired = expiredRows(policy);
  for (const table of ['outbox_events', 'consumer_inbox', 'delay_assessments'] as const) {
    for (let batch = 0; batch < options.maxBatchesPerTable; batch += 1) {
      const count = await prisma.$executeRaw`
        DELETE FROM ${Prisma.raw(table)}
        WHERE ctid = ANY(ARRAY(
          SELECT t.ctid ${expired[table]}
          LIMIT ${BATCH_SIZE}
          FOR UPDATE OF t SKIP LOCKED
        ))
      `;
      deleted[table] += count;
      if (count < BATCH_SIZE) {
        break;
      }
    }
  }
  return deleted;
}
