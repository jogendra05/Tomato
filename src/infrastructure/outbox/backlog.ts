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
    SELECT
      COUNT(*) FILTER (WHERE dead_lettered_at IS NOT NULL)::int AS dead_lettered,
      GREATEST(0, COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(available_at)
        FILTER (WHERE dead_lettered_at IS NULL)), 0))::float8 AS oldest_waiting_seconds
    FROM outbox_events
    WHERE published_at IS NULL
  `;
  return {
    deadLettered: rows[0]?.dead_lettered ?? 0,
    oldestWaitingSeconds: rows[0]?.oldest_waiting_seconds ?? 0,
  };
}
