import { open, rm } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { z } from 'zod';
import { EnvValidationError, loadEnv } from '../config/env.js';
import { ensureAdmin } from '../modules/actors/admin.service.js';
import { signAccessToken } from '../shared/auth/jwt.js';
import { disconnectPrisma, getPrismaClient } from '../shared/database/prisma.js';

const USAGE = `Usage: create-admin --token-file <path> [--user-id <admin-uuid>]

Creates an ADMIN account and writes its access token to a new file readable only by you.
With --user-id, issues a new token for an existing active admin instead.
The token is never printed. It expires after JWT_TTL_SECONDS.`;

class UsageError extends Error {}

function readArguments(): { tokenFile: string; userId?: string } | null {
  let values: { 'token-file'?: string; 'user-id'?: string; help?: boolean };
  try {
    ({ values } = parseArgs({
      options: {
        'token-file': { type: 'string' },
        'user-id': { type: 'string' },
        help: { type: 'boolean' },
      },
    }));
  } catch (error: unknown) {
    throw new UsageError(error instanceof Error ? error.message : 'Invalid arguments');
  }
  if (values.help) {
    return null;
  }
  if (!values['token-file']) {
    throw new UsageError('--token-file is required');
  }
  const userId = values['user-id'];
  if (userId !== undefined && !z.string().uuid().safeParse(userId).success) {
    throw new UsageError('--user-id must be a UUID');
  }
  return { tokenFile: values['token-file'], userId };
}

async function main(): Promise<void> {
  const args = readArguments();
  if (!args) {
    console.log(USAGE);
    return;
  }
  const env = loadEnv();

  // Reserve the file first so a bad path cannot leave behind an admin nobody has a token for.
  // "wx" refuses to overwrite an existing file or follow a planted symlink.
  const file = await open(args.tokenFile, 'wx', 0o600);
  let completed = false;
  try {
    const prisma = getPrismaClient({
      databaseUrl: env.DATABASE_URL,
      connectionLimit: 1,
      role: 'api',
    });
    const admin = await ensureAdmin(prisma, args.userId);
    const token = await signAccessToken(
      { userId: admin.id, role: 'ADMIN' },
      env,
      env.JWT_TTL_SECONDS,
    );
    await file.writeFile(`${token}\n`);
    completed = true;
    console.log(
      JSON.stringify({
        admin_id: admin.id,
        created: admin.created,
        token_file: args.tokenFile,
        expires_in_seconds: env.JWT_TTL_SECONDS,
      }),
    );
  } finally {
    await file.close();
    if (!completed) {
      await rm(args.tokenFile, { force: true });
    }
    await disconnectPrisma();
  }
}

function describeFailure(error: unknown): string {
  if (error instanceof UsageError) {
    return `${error.message}\n\n${USAGE}`;
  }
  if (error instanceof EnvValidationError) {
    return error.message;
  }
  const code =
    typeof error === 'object' && error !== null && 'code' in error ? String(error.code) : '';
  if (code === 'EEXIST') {
    return 'The token file already exists. Choose a new path.';
  }
  if (error instanceof Error && error.message.startsWith('--user-id')) {
    return error.message;
  }
  // Database errors can carry connection details, so only their code is shown.
  return `Admin creation failed${code ? ` (${code})` : ''}. Check the token path and DATABASE_URL.`;
}

main().catch((error: unknown) => {
  console.error(describeFailure(error));
  process.exitCode = 1;
});
