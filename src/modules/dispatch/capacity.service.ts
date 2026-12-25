import type { PrismaClient } from '@prisma/client';
import { DISPATCH_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { getLogger } from '../../shared/observability/logger.js';

const MAX_REPAIRS_PER_RUN = 50;

/**
 * Finds riders whose `active_load` differs from the offers that hold a reservation, and corrects
 * the counter. The offers are the source of truth and are never changed. Under the rider lock no
 * reservation can start or end, so valid assignments made meanwhile are counted.
 */
export async function reconcileRiderCapacity(
  prisma: PrismaClient,
): Promise<{ mismatched: number; repaired: number }> {
  const suspects = await prisma.$queryRaw<Array<{ rider_id: string }>>`
    SELECT r.user_id AS rider_id
    FROM riders r
    LEFT JOIN (
      SELECT rider_id, COUNT(*)::int AS held
      FROM offers
      WHERE status IN ('PENDING', 'ACCEPTED') AND reservation_released_at IS NULL
      GROUP BY rider_id
    ) active ON active.rider_id = r.user_id
    WHERE r.active_load <> COALESCE(active.held, 0)
    ORDER BY r.user_id
    LIMIT ${MAX_REPAIRS_PER_RUN}
  `;

  let mismatched = 0;
  let repaired = 0;
  for (const { rider_id: riderId } of suspects) {
    try {
      await prisma.$transaction(async (tx) => {
        const riders = await tx.$queryRaw<Array<{ active_load: number; capacity: number }>>`
          SELECT active_load, capacity FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE
        `;
        const counts = await tx.$queryRaw<Array<{ held: number }>>`
          SELECT COUNT(*)::int AS held FROM offers
          WHERE rider_id = ${riderId}::uuid
            AND status IN ('PENDING', 'ACCEPTED')
            AND reservation_released_at IS NULL
        `;
        const rider = riders[0];
        const held = counts[0]?.held;
        if (!rider || held === undefined || rider.active_load === held) {
          return;
        }
        mismatched += 1;
        const details = { rider_id: riderId, ...rider, held_reservations: held };
        if (held > rider.capacity) {
          getLogger().error(details, 'Rider holds more offers than capacity; not repaired');
          return;
        }
        await tx.$executeRaw`
          UPDATE riders SET active_load = ${held} WHERE user_id = ${riderId}::uuid
        `;
        repaired += 1;
        getLogger().error(details, 'Rider load did not match its offers; repaired');
      }, DISPATCH_TRANSACTION_OPTIONS);
    } catch (error: unknown) {
      getLogger().error({ err: error, rider_id: riderId }, 'Rider capacity check failed');
    }
  }
  return { mismatched, repaired };
}
