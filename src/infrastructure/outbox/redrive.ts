import { Prisma, type PrismaClient } from '@prisma/client';
import { parseEventEnvelope } from '../../shared/kafka/event-envelope.js';

export type RedriveResult = {
  /** Reset, or in a dry run would be reset. The worker publishes them. */
  redriven: string[];
  /** Still malformed. Sending them again would only dead-letter them again. */
  invalid: string[];
};

/**
 * Queues dead-lettered events again, or one named event even if it was published, for a message
 * that a consumer moved to the dead-letter topic. Event IDs do not change, so consumers skip an event they
 * already handled. Row locks keep two redrives, or a redrive and the relay, apart.
 */
export async function redriveOutbox(
  prisma: PrismaClient,
  options: { eventId?: string; eventType?: string; limit: number; dryRun: boolean },
): Promise<RedriveResult> {
  return await prisma.$transaction(async (tx) => {
    const rows = await tx.$queryRaw<Array<{ id: string; payload: Prisma.JsonValue }>>`
      SELECT id, payload FROM outbox_events
      WHERE ${
        options.eventId
          ? Prisma.sql`id = ${options.eventId}::uuid
              AND (dead_lettered_at IS NOT NULL OR published_at IS NOT NULL)`
          : Prisma.sql`dead_lettered_at IS NOT NULL AND published_at IS NULL`
      }
        ${options.eventType ? Prisma.sql`AND event_type = ${options.eventType}` : Prisma.empty}
      ORDER BY created_at
      LIMIT ${options.limit}
      FOR UPDATE SKIP LOCKED
    `;
    const result: RedriveResult = { redriven: [], invalid: [] };
    for (const row of rows) {
      try {
        const envelope = parseEventEnvelope(row.payload);
        (envelope.event_id === row.id ? result.redriven : result.invalid).push(row.id);
      } catch {
        result.invalid.push(row.id);
      }
    }
    if (!options.dryRun && result.redriven.length > 0) {
      await tx.$executeRaw`
        UPDATE outbox_events
        SET dead_lettered_at = NULL, published_at = NULL, attempt_count = 0, available_at = NOW(),
            locked_by = NULL, locked_at = NULL, lease_expires_at = NULL
        WHERE id = ANY(${result.redriven}::uuid[])
      `;
    }
    return result;
  });
}
