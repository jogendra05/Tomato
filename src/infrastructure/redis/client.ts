import { Redis } from 'ioredis';
import { getLogger } from '../../shared/observability/logger.js';

const REDIS_CONNECT_TIMEOUT_MS = 2000;
const REDIS_COMMAND_TIMEOUT_MS = 2000;
const REDIS_RETRY_BASE_DELAY_MS = 200;
const REDIS_RETRY_MAX_DELAY_MS = 2000;
const REDIS_ERROR_LOG_INTERVAL_MS = 5000;
const REDIS_READY_WAIT_TIMEOUT_MS = 2000;

let redisClient: Redis | undefined;
let redisDisconnectPromise: Promise<void> | undefined;
let lastRedisErrorLogAt = 0;

function redisRetryDelayMs(times: number): number {
  return Math.min(times * REDIS_RETRY_BASE_DELAY_MS, REDIS_RETRY_MAX_DELAY_MS);
}

function logRedisError(error: unknown): void {
  const now = Date.now();
  if (now - lastRedisErrorLogAt < REDIS_ERROR_LOG_INTERVAL_MS) {
    return;
  }
  lastRedisErrorLogAt = now;
  getLogger().error({ err: error }, 'Redis client error');
}

async function waitUntilRedisReady(client: Redis, timeoutMs: number): Promise<void> {
  if (client.status === 'ready') {
    return;
  }

  await new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error('Redis did not become ready before timeout'));
    }, timeoutMs);

    const onReady = (): void => {
      cleanup();
      resolve();
    };

    const onEnd = (): void => {
      cleanup();
      reject(new Error('Redis connection ended before becoming ready'));
    };

    const cleanup = (): void => {
      clearTimeout(timeout);
      client.off('ready', onReady);
      client.off('end', onEnd);
    };

    client.once('ready', onReady);
    client.once('end', onEnd);

    if (client.status === 'ready') {
      onReady();
      return;
    }
    if (client.status === 'end') {
      onEnd();
    }
  });
}

export function getRedisClient(redisUrl: string): Redis {
  if (!redisClient) {
    redisClient = new Redis(redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: 1,
      enableReadyCheck: true,
      enableOfflineQueue: false,
      connectTimeout: REDIS_CONNECT_TIMEOUT_MS,
      // A frozen server keeps the socket open, so without this a command would wait forever.
      commandTimeout: REDIS_COMMAND_TIMEOUT_MS,
      retryStrategy: redisRetryDelayMs,
    });

    redisClient.on('error', (error: unknown) => {
      logRedisError(error);
    });
    redisClient.on('ready', () => {
      lastRedisErrorLogAt = 0;
    });
  }

  return redisClient;
}

export function peekRedisClient(): Redis | undefined {
  return redisClient;
}

export async function connectRedis(
  client: Redis,
  timeoutMs: number = REDIS_READY_WAIT_TIMEOUT_MS,
): Promise<void> {
  if (client.status === 'ready') {
    return;
  }

  if (
    client.status === 'reconnecting' ||
    client.status === 'connecting' ||
    client.status === 'connect'
  ) {
    await waitUntilRedisReady(client, timeoutMs);
    return;
  }

  if (client.status === 'wait' || client.status === 'end' || client.status === 'close') {
    await client.connect();
  }
}

export async function pingRedis(client: Redis, timeoutMs: number): Promise<void> {
  await connectRedis(client, timeoutMs);
  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      client.ping(),
      new Promise<never>((_, reject) => {
        timeout = setTimeout(() => {
          reject(new Error('Redis health check timed out'));
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timeout) {
      clearTimeout(timeout);
    }
  }
}

export async function disconnectRedis(): Promise<void> {
  if (redisDisconnectPromise) {
    await redisDisconnectPromise;
    return;
  }
  if (!redisClient) {
    return;
  }

  const client = redisClient;
  redisClient = undefined;

  redisDisconnectPromise = (async () => {
    client.removeAllListeners();
    client.on('error', () => {
      // Ignore connection errors while the process is shutting down.
    });

    try {
      if (
        client.status === 'end' ||
        client.status === 'wait' ||
        client.status === 'close' ||
        client.status === 'reconnecting'
      ) {
        client.disconnect();
        return;
      }
      await client.quit();
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Redis disconnect failed; forcing close');
      try {
        client.disconnect();
      } catch {
        // The client is already closed or was never connected.
      }
    }
  })();

  try {
    await redisDisconnectPromise;
  } finally {
    redisDisconnectPromise = undefined;
  }
}
