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

type ClaimOptions = {
  workerId: string;
  batchSize: number;
  leaseSeconds: number;
};

export type OutboxClaim = {
  events: ClaimedOutboxEvent[];
  /** Milliseconds until another row can be claimed; null when no unpublished row is left. */
  nextDueInMs: number | null;
};

/**
 * Claims due rows, oldest first, and reports when the next one is due, in one statement. That
 * lets an idle worker sleep instead of polling. A single statement commits on its own.
 */
export async function claimDueOutbox(
  prisma: PrismaClient,
  options: ClaimOptions,
): Promise<OutboxClaim> {
  const batchSize = Math.max(1, Math.floor(options.batchSize));
  const leaseSeconds = Math.max(1, Math.floor(options.leaseSeconds));

  const rows = await prisma.$queryRaw<Array<Partial<ClaimRow> & { next_due_ms: number | null }>>`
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
    ), claimed AS (
      UPDATE outbox_events AS o
      SET locked_by = ${options.workerId},
          locked_at = NOW(),
          lease_expires_at = NOW() + (${leaseSeconds} * INTERVAL '1 second'),
          attempt_count = o.attempt_count + 1
      FROM claimable
      WHERE o.id = claimable.id
      RETURNING o.id, o.aggregate_id, o.event_type, o.schema_version, o.payload, o.attempt_count,
        o.available_at, o.created_at
    ), next_due AS (
      SELECT MIN(GREATEST(available_at, COALESCE(lease_expires_at, available_at))) AS at
      FROM outbox_events
      WHERE published_at IS NULL
        AND dead_lettered_at IS NULL
        AND id NOT IN (SELECT id FROM claimable)
    )
    SELECT claimed.id, claimed.aggregate_id, claimed.event_type, claimed.schema_version,
      claimed.payload, claimed.attempt_count,
      -- GREATEST ignores NULL, so without the CASE an empty outbox would report "due now".
      CASE WHEN next_due.at IS NOT NULL
        THEN (GREATEST(0, EXTRACT(EPOCH FROM next_due.at - NOW())) * 1000)::float8
      END AS next_due_ms
    FROM next_due
    LEFT JOIN claimed ON TRUE
    ORDER BY claimed.available_at, claimed.created_at
  `;

  return {
    // Without a claimed row, the join still returns one row that carries only the next due time.
    events: rows
      .filter((row): row is ClaimRow & { next_due_ms: number | null } => Boolean(row.id))
      .map((row) => ({
        id: row.id,
        aggregateId: row.aggregate_id,
        eventType: row.event_type,
        schemaVersion: row.schema_version,
        payload: row.payload,
        attemptCount: row.attempt_count,
      })),
    nextDueInMs: rows[0]?.next_due_ms ?? null,
  };
}

export async function claimOutboxBatch(
  prisma: PrismaClient,
  options: ClaimOptions,
): Promise<ClaimedOutboxEvent[]> {
  return (await claimDueOutbox(prisma, options)).events;
}

/** Marks rows this worker still owns. Returns how many it marked. */
export async function markOutboxBatchPublished(
  prisma: PrismaClient,
  options: { eventIds: string[]; workerId: string },
): Promise<number> {
  return await prisma.$executeRaw`
    UPDATE outbox_events
    SET published_at = NOW(),
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL,
        last_error = NULL
    WHERE id = ANY(${options.eventIds}::uuid[])
      AND locked_by = ${options.workerId}
      AND published_at IS NULL
  `;
}

/**
 * Hands rows back when Kafka is unavailable. The attempt is not counted, because the limit is for
 * events Kafka refuses, and the rows keep their place in the queue.
 */
export async function releaseOutboxBatch(
  prisma: PrismaClient,
  options: { eventIds: string[]; workerId: string; lastError: string },
): Promise<number> {
  return await prisma.$executeRaw`
    UPDATE outbox_events
    SET last_error = ${options.lastError},
        attempt_count = GREATEST(attempt_count - 1, 0),
        locked_by = NULL,
        locked_at = NULL,
        lease_expires_at = NULL
    WHERE id = ANY(${options.eventIds}::uuid[])
      AND locked_by = ${options.workerId}
      AND published_at IS NULL
      AND dead_lettered_at IS NULL
  `;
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
