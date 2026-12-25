import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../config/env.js';
import { deleteExpiredRows, retentionPolicyFromEnv } from '../infrastructure/database/retention.js';
import { readOutboxBacklog } from '../infrastructure/outbox/backlog.js';
import { cleanupRiderLocations } from '../infrastructure/redis/location-cleanup.js';
import { reconcileRiderCapacity } from '../modules/dispatch/capacity.service.js';
import { repairAcceptanceDeadlines } from '../modules/orders/acceptance-deadline.js';
import { listOrdersNeedingAttention } from '../modules/orders/redrive.service.js';
import { getLogger } from '../shared/observability/logger.js';

const REDIS_CLEANUP_INTERVAL_MS = 60_000;
const BACKLOG_WARNING_SECONDS = 60;
const MAX_REPORTED_ORDERS = 20;
/** Bounds one run. The next run continues with whatever is left. */
const MAX_CLEANUP_BATCHES = 20;

/** Runs `task` now and then again `intervalMs` after it finishes. A failure waits for the next run. */
function repeat(
  name: string,
  intervalMs: number,
  task: () => Promise<void>,
): { stop: () => Promise<void> } {
  let stopped = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> = Promise.resolve();
  const run = (): void => {
    inFlight = task()
      .catch((error: unknown) => {
        getLogger().error({ err: error, task: name }, 'Maintenance task failed');
      })
      .finally(() => {
        if (!stopped) {
          timer = setTimeout(run, intervalMs);
        }
      });
  };
  run();
  return {
    stop: async () => {
      stopped = true;
      clearTimeout(timer);
      await inFlight;
    },
  };
}

export function startMaintenance(options: { prisma: PrismaClient; redis: Redis; env: Env }): {
  stop: () => Promise<void>;
} {
  const tasks = [
    // Costs no PostgreSQL statements, so it can run often.
    repeat('rider_locations', REDIS_CLEANUP_INTERVAL_MS, async () => {
      const result = await cleanupRiderLocations(options.redis, {
        offlineSeconds: options.env.RIDER_OFFLINE_SECONDS,
      });
      if (result.removedFromGeo > 0 || result.forgotten > 0) {
        getLogger().info(result, 'Removed offline rider locations');
      }
    }),
    repeat('database', options.env.MAINTENANCE_INTERVAL_SECONDS * 1000, async () => {
      await reconcileRiderCapacity(options.prisma);
      const backlog = await readOutboxBacklog(options.prisma);
      if (backlog.deadLettered > 0 || backlog.oldestWaitingSeconds > BACKLOG_WARNING_SECONDS) {
        getLogger().error(backlog, 'Outbox has undelivered events; see outbox:redrive');
      }
      const repaired = await repairAcceptanceDeadlines(
        options.prisma,
        options.env.RESTAURANT_ACCEPT_TIMEOUT_SECONDS,
      );
      if (repaired.expired > 0 || repaired.started > 0) {
        getLogger().warn(repaired, 'Repaired missing acceptance deadlines');
      }
      const waiting = await listOrdersNeedingAttention(options.prisma, {
        limit: MAX_REPORTED_ORDERS,
        strandedAfterSeconds: options.env.WORKER_IDLE_POLL_SECONDS * 2,
      });
      if (waiting.length > 0) {
        getLogger().error(
          { alert: true, orders: waiting },
          'Orders need an operator; see order:redrive',
        );
      }
    }),
    repeat('retention', options.env.CLEANUP_INTERVAL_SECONDS * 1000, async () => {
      const deleted = await deleteExpiredRows(options.prisma, retentionPolicyFromEnv(options.env), {
        maxBatchesPerTable: MAX_CLEANUP_BATCHES,
      });
      if (Object.values(deleted).some((count) => count > 0)) {
        getLogger().info(deleted, 'Deleted expired rows');
      }
    }),
  ];
  return {
    stop: async () => {
      await Promise.all(tasks.map((task) => task.stop()));
    },
  };
}
