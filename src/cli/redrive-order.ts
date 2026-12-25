import { z } from 'zod';
import { loadEnv } from '../config/env.js';
import { listOrdersNeedingAttention, redriveOrder } from '../modules/orders/redrive.service.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';
import { readCliOptions, runCli } from './run-cli.js';

const USAGE = `Usage: redrive-order --list [--limit <n>]
       redrive-order --order-id <uuid> [--dry-run]

--list shows the orders that need an operator, oldest first (default limit 100, at most 1000).
--order-id starts one order again: a new round of dispatch, or a new deadline for the restaurant.
The running worker picks it up within WORKER_IDLE_POLL_SECONDS. Repeating this is safe.
To give up on an order instead, cancel it as an administrator; a paid order is then marked for
refund.`;

const optionsSchema = z
  .object({
    list: z.boolean().default(false),
    'order-id': z.string().uuid().optional(),
    limit: z.coerce.number().int().min(1).max(1000).default(100),
    'dry-run': z.boolean().default(false),
  })
  .refine((value) => value.list !== Boolean(value['order-id']));

runCli('Order redrive', USAGE, async () => {
  const args = readCliOptions(
    USAGE,
    {
      list: { type: 'boolean' },
      'order-id': { type: 'string' },
      limit: { type: 'string' },
      'dry-run': { type: 'boolean' },
    },
    optionsSchema,
  );
  if (!args) {
    return;
  }
  const env = loadEnv();
  const strandedAfterSeconds = env.WORKER_IDLE_POLL_SECONDS * 2;
  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: 1,
    role: 'worker',
  });
  try {
    if (!args['order-id']) {
      const orders = await listOrdersNeedingAttention(prisma, {
        limit: args.limit,
        strandedAfterSeconds,
      });
      console.log(JSON.stringify({ orders }));
      return;
    }
    const result = await redriveOrder(prisma, {
      orderId: args['order-id'],
      acceptTimeoutSeconds: env.RESTAURANT_ACCEPT_TIMEOUT_SECONDS,
      strandedAfterSeconds,
      dryRun: args['dry-run'],
    });
    console.log(JSON.stringify({ dry_run: args['dry-run'], order_id: args['order-id'], result }));
    if (result === 'NOT_FOUND' || result === 'NOTHING_TO_DO') {
      process.exitCode = 1;
    }
  } finally {
    await disconnectPrisma();
  }
});
