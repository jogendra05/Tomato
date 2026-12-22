import { Redis } from 'ioredis';
import { getLogger } from '../../shared/observability/logger.js';

let redisClient: Redis | undefined;

export function getRedisClient(redisUrl: string): Redis {
  if (!redisClient) {
    redisClient = new Redis(redisUrl, {
      lazyConnect: true,
      maxRetriesPerRequest: 1,
      enableReadyCheck: true,
      enableOfflineQueue: false,
      connectTimeout: 2000,
      retryStrategy: () => null,
    });

    redisClient.on('error', (error: unknown) => {
      getLogger().error({ err: error }, 'Redis client error');
    });
  }

  return redisClient;
}

export function peekRedisClient(): Redis | undefined {
  return redisClient;
}

export async function connectRedis(client: Redis): Promise<void> {
  if (client.status === 'wait' || client.status === 'end' || client.status === 'close') {
    await client.connect();
  }
}

export async function pingRedis(client: Redis, timeoutMs: number): Promise<void> {
  await connectRedis(client);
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
  if (!redisClient) {
    return;
  }
  const client = redisClient;
  redisClient = undefined;
  client.removeAllListeners();
  if (client.status === 'end' || client.status === 'wait') {
    client.disconnect();
    return;
  }
  await client.quit();
}
