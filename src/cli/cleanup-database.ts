import { z } from 'zod';
import { loadEnv } from '../config/env.js';
import {
  countExpiredRows,
  deleteExpiredRows,
  retentionPolicyFromEnv,
} from '../infrastructure/database/retention.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';
import { readCliOptions, runCli } from './run-cli.js';

const USAGE = `Usage: cleanup-database [--dry-run]

Deletes published outbox events of finished orders, old consumer records and old delay assessments,
in small batches. The worker does the same every CLEANUP_INTERVAL_SECONDS. --dry-run only counts.
Orders, payments, offers and order history are never deleted.`;

const MAX_BATCHES = 1000;

runCli('Cleanup', USAGE, async () => {
  const args = readCliOptions(
    USAGE,
    { 'dry-run': { type: 'boolean' } },
    z.object({ 'dry-run': z.boolean().default(false) }),
  );
  if (!args) {
    return;
  }
  const env = loadEnv();
  const policy = retentionPolicyFromEnv(env);
  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: 1,
    role: 'worker',
  });
  try {
    const rows = args['dry-run']
      ? await countExpiredRows(prisma, policy)
      : await deleteExpiredRows(prisma, policy, { maxBatchesPerTable: MAX_BATCHES });
    console.log(JSON.stringify({ dry_run: args['dry-run'], policy, rows }));
  } finally {
    await disconnectPrisma();
  }
});
