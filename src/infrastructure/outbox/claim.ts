import type { Prisma, PrismaClient } from '@prisma/client';

export type ClaimedOutboxEvent = {
  id: string;
  aggregateId: string;
  eventType: string;
  schemaVersion: number;
  payload: Prisma.JsonValue;
  attemptCount: number;
};

type ClaimRow = {
  id: string;
  aggregate_id: string;
  event_type: string;
  schema_version: number;
  payload: Prisma.JsonValue;
  attempt_count: number;
};

export async function claimOutboxBatch(
  prisma: PrismaClient,
  options: {
    workerId: string;
    batchSize: number;
    leaseSeconds: number;
  },
): Promise<ClaimedOutboxEvent[]> {
  const batchSize = Math.max(1, Math.floor(options.batchSize));
  const leaseSeconds = Math.max(1, Math.floor(options.leaseSeconds));

  const rows = await prisma.$transaction(async (tx) => {
    return await tx.$queryRaw<ClaimRow[]>`
      WITH claimable AS (
        SELECT id
        FROM outbox_events
        WHERE published_at IS NULL
          AND dead_lettered_at IS NULL
          AND available_at <= NOW()
          AND (lease_expires_at IS NULL OR lease_expires_at < NOW())
        ORDER BY available_at, created_at
        LIMIT ${batchSize}
        FOR UPDATE SKIP LOCKED
      )
      UPDATE outbox_events AS o
      SET locked_by = ${options.workerId},
          locked_at = NOW(),
          lease_expires_at = NOW() + (${leaseSeconds} * INTERVAL '1 second'),
          attempt_count = o.attempt_count + 1
      FROM claimable
      WHERE o.id = claimable.id
      RETURNING o.id, o.aggregate_id, o.event_type, o.schema_version, o.payload, o.attempt_count
    `;
  });

  return rows.map((row) => ({
    id: row.id,
    aggregateId: row.aggregate_id,
    eventType: row.event_type,
    schemaVersion: row.schema_version,
    payload: row.payload,
    attemptCount: row.attempt_count,
  }));
}

export async function markOutboxPublished(
  prisma: PrismaClient,
  options: { eventId: string; workerId: string },
): Promise<boolean> {
  const updated = await prisma.$executeRaw`
    UPDATE outbox_events
    SET published_at = NOW(),
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        last_error = NULL
    WHERE id = ${options.eventId}::uuid
      AND locked_by = ${options.workerId}
      AND published_at IS NULL
  `;
  return updated > 0;
}

export async function markOutboxRetry(
  prisma: PrismaClient,
  options: {
    eventId: string;
    workerId: string;
    lastError: string;
    delayMs: number;
  },
): Promise<boolean> {
  const delayMs = Math.max(0, Math.floor(options.delayMs));
  const updated = await prisma.$executeRaw`
    UPDATE outbox_events
    SET last_error = ${options.lastError},
        available_at = NOW() + (${delayMs} * INTERVAL '1 millisecond'),
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL
    WHERE id = ${options.eventId}::uuid
      AND locked_by = ${options.workerId}
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
  `;
  return updated > 0;
}

export async function markOutboxDeadLettered(
  prisma: PrismaClient,
  options: { eventId: string; workerId: string; lastError: string },
): Promise<boolean> {
  const updated = await prisma.$executeRaw`
    UPDATE outbox_events
    SET dead_lettered_at = NOW(),
        last_error = ${options.lastError},
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL
    WHERE id = ${options.eventId}::uuid
      AND locked_by = ${options.workerId}
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
  `;
  return updated > 0;
}
