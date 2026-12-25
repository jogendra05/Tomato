import type { PrismaClient } from '@prisma/client';

export type OutboxBacklog = {
  deadLettered: number;
  /** Seconds the oldest due event has been waiting for Kafka; 0 when none is waiting. */
  oldestWaitingSeconds: number;
};

export async function readOutboxBacklog(prisma: PrismaClient): Promise<OutboxBacklog> {
  const rows = await prisma.$queryRaw<
    Array<{ dead_lettered: number; oldest_waiting_seconds: number }>
  >`
    -- Two reads, because each condition has its own partial index.
    SELECT
      (
        SELECT COUNT(*)::int FROM outbox_events
        WHERE published_at IS NULL AND dead_lettered_at IS NOT NULL
      ) AS dead_lettered,
      (
        SELECT GREATEST(0, COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(available_at)), 0))::float8
        FROM outbox_events
        WHERE published_at IS NULL AND dead_lettered_at IS NULL
      ) AS oldest_waiting_seconds
  `;
  return {
    deadLettered: rows[0]?.dead_lettered ?? 0,
    oldestWaitingSeconds: rows[0]?.oldest_waiting_seconds ?? 0,
  };
}
