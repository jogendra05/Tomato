import { PrismaClient } from '@prisma/client';
import { DB_SOCKET_TIMEOUT_SECONDS } from '../../config/constants.js';
import { getLogger } from '../observability/logger.js';

export type PrismaProcessRole = 'api' | 'worker';

let prismaClient: PrismaClient | undefined;

/** Adds the pool size, and a query time limit unless the URL already sets one. */
export function withConnectionSettings(databaseUrl: string, connectionLimit: number): string {
  try {
    const url = new URL(databaseUrl);
    url.searchParams.set('connection_limit', String(connectionLimit));
    if (!url.searchParams.has('socket_timeout')) {
      url.searchParams.set('socket_timeout', String(DB_SOCKET_TIMEOUT_SECONDS));
    }
    return url.toString();
  } catch {
    const separator = databaseUrl.includes('?') ? '&' : '?';
    return `${databaseUrl}${separator}connection_limit=${connectionLimit}&socket_timeout=${DB_SOCKET_TIMEOUT_SECONDS}`;
  }
}

export function getPrismaClient(options: {
  databaseUrl: string;
  connectionLimit: number;
  role: PrismaProcessRole;
}): PrismaClient {
  if (!prismaClient) {
    prismaClient = new PrismaClient({
      datasources: {
        db: {
          url: withConnectionSettings(options.databaseUrl, options.connectionLimit),
        },
      },
      log: [],
    });
    getLogger().debug({ role: options.role }, 'Prisma client created');
  }

  return prismaClient;
}

export function peekPrismaClient(): PrismaClient | undefined {
  return prismaClient;
}

export async function pingPrisma(client: PrismaClient, timeoutMs: number): Promise<void> {
  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      client.$queryRaw`SELECT 1`,
      new Promise<never>((_, reject) => {
        timeout = setTimeout(() => {
          reject(new Error('PostgreSQL health check timed out'));
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timeout) {
      clearTimeout(timeout);
    }
  }
}

let prismaDisconnectPromise: Promise<void> | undefined;

export async function disconnectPrisma(): Promise<void> {
  if (prismaDisconnectPromise) {
    await prismaDisconnectPromise;
    return;
  }
  if (!prismaClient) {
    return;
  }

  const client = prismaClient;
  prismaClient = undefined;

  prismaDisconnectPromise = (async () => {
    try {
      await client.$disconnect();
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Prisma disconnect failed');
    }
  })();

  try {
    await prismaDisconnectPromise;
  } finally {
    prismaDisconnectPromise = undefined;
  }
}
