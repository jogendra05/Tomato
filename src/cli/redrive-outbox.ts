import { z } from 'zod';
import { loadEnv } from '../config/env.js';
import { redriveOutbox } from '../infrastructure/outbox/redrive.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';
import { readCliOptions, runCli } from './run-cli.js';

const USAGE = `Usage: redrive-outbox [--dry-run] [--event-id <uuid>] [--event-type <type>] [--limit <n>]

Queues dead-lettered outbox events again, oldest first (default limit 100, at most 1000).
With --event-id, also resends an event that was already published.
The running worker publishes them within WORKER_IDLE_POLL_SECONDS. Consumers skip events they
already handled, so repeating this is safe. Malformed events are listed and left alone.`;

const optionsSchema = z.object({
  'event-id': z.string().uuid().optional(),
  'event-type': z.string().min(1).optional(),
  limit: z.coerce.number().int().min(1).max(1000).default(100),
  'dry-run': z.boolean().default(false),
});

runCli('Redrive', USAGE, async () => {
  const args = readCliOptions(
    USAGE,
    {
      'event-id': { type: 'string' },
      'event-type': { type: 'string' },
      limit: { type: 'string' },
      'dry-run': { type: 'boolean' },
    },
    optionsSchema,
  );
  if (!args) {
    return;
  }
  const env = loadEnv();
  try {
    const result = await redriveOutbox(
      getPrismaClient({ databaseUrl: env.DATABASE_URL, connectionLimit: 1, role: 'worker' }),
      {
        eventId: args['event-id'],
        eventType: args['event-type'],
        limit: args.limit,
        dryRun: args['dry-run'],
      },
    );
    console.log(JSON.stringify({ dry_run: args['dry-run'], ...result }));
  } finally {
    await disconnectPrisma();
  }
});
