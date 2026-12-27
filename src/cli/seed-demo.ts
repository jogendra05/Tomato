import { z } from 'zod';
import { loadEnv } from '../config/env.js';
import { seedDemoAccounts } from '../modules/auth/demo-accounts.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';
import { readCliOptions, runCli } from './run-cli.js';

const USAGE = `Usage: seed-demo

Creates the demo accounts admin@tomato.test, customer@tomato.test, restaurant@tomato.test and
rider@tomato.test, or resets them if they exist. The password is public (see README.md) and one
account is an ADMIN, so run this only on a demo deployment. Prints emails and IDs, never tokens.`;

runCli('Demo seed', USAGE, async () => {
  if (!readCliOptions(USAGE, {}, z.object({}))) {
    return;
  }
  const env = loadEnv();
  const prisma = getPrismaClient({
    databaseUrl: env.DATABASE_URL,
    connectionLimit: 1,
    role: 'api',
  });
  try {
    console.log(JSON.stringify({ accounts: await seedDemoAccounts(prisma) }, null, 2));
  } finally {
    await disconnectPrisma();
  }
});
