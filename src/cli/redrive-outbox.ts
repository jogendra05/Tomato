import { parseArgs } from 'node:util';
import { z } from 'zod';
import { EnvValidationError, loadEnv } from '../config/env.js';
import { redriveOutbox } from '../infrastructure/outbox/redrive.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';

const USAGE = `Usage: redrive-outbox [--dry-run] [--event-id <uuid>] [--event-type <type>] [--limit <n>]

Queues dead-lettered outbox events again, oldest first (default limit 100, at most 1000).
With --event-id, also resends an event that was already published.
The running worker publishes them within WORKER_IDLE_POLL_SECONDS. Consumers skip events they
already handled, so repeating this is safe. Malformed events are listed and left alone.`;

class UsageError extends Error {}

const optionsSchema = z.object({
  'event-id': z.string().uuid().optional(),
  'event-type': z.string().min(1).optional(),
  limit: z.coerce.number().int().min(1).max(1000).default(100),
  'dry-run': z.boolean().default(false),
});

function readArguments(): z.infer<typeof optionsSchema> | null {
  let values: Record<string, string | boolean | undefined>;
  try {
    ({ values } = parseArgs({
      options: {
        'event-id': { type: 'string' },
        'event-type': { type: 'string' },
        limit: { type: 'string' },
        'dry-run': { type: 'boolean' },
        help: { type: 'boolean' },
      },
    }));
  } catch (error: unknown) {
    throw new UsageError(error instanceof Error ? error.message : 'Invalid arguments');
  }
  if (values.help) {
    return null;
  }
  const parsed = optionsSchema.safeParse(values);
  if (!parsed.success) {
    throw new UsageError(
      `Invalid value for --${parsed.error.issues[0]?.path.join('.') ?? 'option'}`,
    );
  }
  return parsed.data;
}

async function main(): Promise<void> {
  const args = readArguments();
  if (!args) {
    console.log(USAGE);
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
}

main().catch((error: unknown) => {
  if (error instanceof UsageError) {
    console.error(`${error.message}\n\n${USAGE}`);
  } else if (error instanceof EnvValidationError) {
    console.error(error.message);
  } else {
    // Database errors can carry connection details, so only their code is shown.
    const code =
      typeof error === 'object' && error !== null && 'code' in error
        ? ` (${String(error.code)})`
        : '';
    console.error(`Redrive failed${code}. Check DATABASE_URL.`);
  }
  process.exitCode = 1;
});
