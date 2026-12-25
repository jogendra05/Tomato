import { randomUUID } from 'node:crypto';
import net from 'node:net';
import { PrismaClient, type OfferStatus } from '@prisma/client';
import { Redis } from 'ioredis';
import pino from 'pino';
import { expect } from 'vitest';
import type { Env } from '../../src/config/env.js';
import {
  RIDER_LAST_SEEN_KEY,
  RIDER_OBSERVATION_KEY,
} from '../../src/infrastructure/redis/location-keys.js';
import { applyLocationUpdate } from '../../src/infrastructure/redis/location-update.js';
import { createLogger, setLogger } from '../../src/shared/observability/logger.js';
import {
  createTempDatabase,
  integrationEnv,
  requireTestEnv,
  waitFor,
  type SeededActors,
} from './integration.js';

export type DispatchFixture = {
  databaseUrl: string;
  redisUrl: string;
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  close: () => Promise<void>;
};

/**
 * Own database and own numbered Redis database, so a test may lose all Redis data or count rows
 * without disturbing other files. Pub/Sub channels are still shared by every Redis database.
 */
export async function openDispatchFixture(
  redisDatabase: number,
  overrides: NodeJS.ProcessEnv = {},
): Promise<DispatchFixture> {
  const database = await createTempDatabase();
  const redisUrl = new URL(requireTestEnv('TOMATO_TEST_REDIS_URL'));
  redisUrl.pathname = `/${redisDatabase}`;
  const prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
  const redis = new Redis(redisUrl.toString());
  await redis.flushdb();
  return {
    databaseUrl: database.url,
    redisUrl: redisUrl.toString(),
    prisma,
    redis,
    env: integrationEnv(database.url, {
      REDIS_URL: redisUrl.toString(),
      KAFKA_BROKERS: requireTestEnv('TOMATO_TEST_KAFKA_BROKERS'),
      ...overrides,
    }),
    close: async () => {
      await redis.flushdb();
      redis.disconnect();
      await prisma.$disconnect();
      await database.drop();
    },
  };
}

/** Paid READY orders that wait for a rider, written directly because only dispatch is tested. */
export async function insertReadyOrders(
  prisma: PrismaClient,
  actors: SeededActors,
  count: number,
  restaurantIndex = 0,
): Promise<string[]> {
  const ids = Array.from({ length: count }, () => randomUUID());
  await prisma.order.createMany({
    data: ids.map((id) => ({
      id,
      customerId: actors.customers[0]!.id,
      restaurantId: actors.restaurants[restaurantIndex]!.id,
      status: 'READY' as const,
      paymentStatus: 'SUCCEEDED' as const,
      dispatchStatus: 'QUEUED' as const,
      totalPaise: 100,
      deliveryLine1: 'Test Road',
      deliveryLat: actors.near.lat,
      deliveryLng: actors.near.lng,
      readyAt: new Date(),
    })),
  });
  return ids;
}

/** One order per entry, already offered to that rider, with the rider's load counted. */
export async function insertOfferedOrders(
  prisma: PrismaClient,
  actors: SeededActors,
  riderIds: string[],
  options: { status: OfferStatus; expiresInMs?: number },
): Promise<Array<{ orderId: string; offerId: string; riderId: string }>> {
  const orderIds = await insertReadyOrders(prisma, actors, riderIds.length);
  const rows = riderIds.map((riderId, index) => ({
    orderId: orderIds[index]!,
    offerId: randomUUID(),
    riderId,
  }));
  await prisma.offer.createMany({
    data: rows.map((row) => ({
      id: row.offerId,
      orderId: row.orderId,
      riderId: row.riderId,
      dispatchRound: 0,
      status: options.status,
      expiresAt: new Date(Date.now() + (options.expiresInMs ?? 60_000)),
    })),
  });
  if (options.status === 'ACCEPTED') {
    await prisma.$executeRaw`
      UPDATE orders SET assigned_rider_id = offers.rider_id, dispatch_status = 'ASSIGNED'
      FROM offers WHERE offers.order_id = orders.id AND orders.id = ANY(${orderIds}::uuid[])
    `;
  }
  await prisma.$executeRaw`
    UPDATE riders SET active_load = (
      SELECT COUNT(*) FROM offers
      WHERE offers.rider_id = riders.user_id AND status IN ('PENDING', 'ACCEPTED')
    )
  `;
  return rows;
}

let nextSequence = 1;

/** Stores a fresh ping for each rider. `distance` moves a rider away from `near`, in degrees. */
export async function pingRiders(
  redis: Redis,
  riderIds: string[],
  near: { lat: number; lng: number },
  distance: (index: number) => number = () => 0,
): Promise<void> {
  nextSequence += 1;
  await Promise.all(
    riderIds.map((riderId, index) =>
      applyLocationUpdate(redis, {
        riderId,
        lat: near.lat,
        lng: near.lng + distance(index),
        sequence: nextSequence,
      }),
    ),
  );
}

/** As if an API had been up and a worker had been watching Redis for the last `seconds`. */
export async function pretendObservedFor(redis: Redis, seconds: number): Promise<void> {
  const now = await redisNowMs(redis);
  await redis.hset(RIDER_OBSERVATION_KEY, { since: now - seconds * 1000, last: now, api: now });
}

export async function pretendLastSeen(
  redis: Redis,
  riderIds: string[],
  secondsAgo: number,
): Promise<void> {
  const seen = (await redisNowMs(redis)) - secondsAgo * 1000;
  await redis.zadd(RIDER_LAST_SEEN_KEY, ...riderIds.flatMap((riderId) => [seen, riderId]));
}

async function redisNowMs(redis: Redis): Promise<number> {
  const [seconds] = await redis.time();
  return Number(seconds) * 1000;
}

/** Every rider's counter equals the offers that hold a slot, and no order has two of them. */
export async function expectLoadsIntact(prisma: PrismaClient): Promise<void> {
  const broken = await prisma.$queryRaw<unknown[]>`
    SELECT user_id, active_load, capacity FROM riders
    WHERE active_load > capacity OR active_load <> (
      SELECT COUNT(*) FROM offers
      WHERE offers.rider_id = riders.user_id AND status IN ('PENDING', 'ACCEPTED')
        AND reservation_released_at IS NULL
    )
  `;
  expect(broken).toEqual([]);
  const doubled = await prisma.$queryRaw<unknown[]>`
    SELECT order_id FROM offers WHERE status IN ('PENDING', 'ACCEPTED')
    GROUP BY order_id HAVING COUNT(*) > 1
  `;
  expect(doubled).toEqual([]);
}

/** Counts every SQL statement of this client, including BEGIN and COMMIT. */
export function createCountingPrisma(
  databaseUrl: string,
  connectionLimit = 3,
): { prisma: PrismaClient; statements: () => number; reset: () => void } {
  const url = new URL(databaseUrl);
  url.searchParams.set('connection_limit', String(connectionLimit));
  const client = new PrismaClient({
    datasources: { db: { url: url.toString() } },
    log: [{ emit: 'event', level: 'query' }],
  });
  let count = 0;
  client.$on('query', () => {
    count += 1;
  });
  return {
    prisma: client as unknown as PrismaClient,
    statements: () => count,
    reset: () => {
      count = 0;
    },
  };
}

/** Deadlocks PostgreSQL has broken in the current database, including ones a retry hid. */
export async function readDeadlocks(prisma: PrismaClient): Promise<number> {
  // Sessions report their statistics with a delay of up to one second.
  await new Promise((resolve) => {
    setTimeout(resolve, 1200);
  });
  await prisma.$queryRaw`SELECT 1`;
  const rows = await prisma.$queryRaw<Array<{ deadlocks: number }>>`
    SELECT deadlocks::int AS deadlocks FROM pg_stat_database WHERE datname = current_database()
  `;
  return rows[0]!.deadlocks;
}

/** Holds a row lock on an order from another session until released. */
export async function holdOrderLock(
  prisma: PrismaClient,
  orderId: string,
): Promise<{ release: () => Promise<void> }> {
  let release = (): void => undefined;
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  let locked = false;
  const transaction = prisma.$transaction(
    async (tx) => {
      await tx.$queryRaw`SELECT id FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`;
      locked = true;
      await released;
    },
    { timeout: 30_000 },
  );
  await waitFor('the order lock', async () => locked);
  return {
    release: async () => {
      release();
      await transaction;
    },
  };
}

export type LogRecord = { level: number; msg: string } & Record<string, unknown>;

/** Collects the application's log records until `restore` is called. */
export function captureLogs(): { records: LogRecord[]; restore: () => void } {
  const records: LogRecord[] = [];
  setLogger(
    pino(
      { level: 'debug' },
      {
        write: (line: string) => {
          records.push(JSON.parse(line) as LogRecord);
        },
      },
    ),
  );
  return {
    records,
    restore: () => {
      setLogger(createLogger({ level: 'silent', name: 'tomato-test' }));
    },
  };
}

export type CuttableProxy = {
  url: string;
  cut: () => void;
  /** Connections still open, but no byte passes until `restore`. */
  freeze: () => void;
  restore: () => void;
  close: () => Promise<void>;
};

/** TCP proxy whose server can become unreachable or frozen, and come back on the same address. */
export async function startCuttableProxy(targetUrl: string): Promise<CuttableProxy> {
  const target = new URL(targetUrl);
  const sockets = new Map<net.Socket, net.Socket>();
  let reachable = true;
  let frozen = false;
  const server = net.createServer((client) => {
    if (!reachable) {
      client.destroy();
      return;
    }
    const upstream = net.connect(Number(target.port), target.hostname);
    for (const [socket, other] of [
      [client, upstream],
      [upstream, client],
    ] as const) {
      sockets.set(socket, other);
      socket.on('error', () => other.destroy());
      socket.on('close', () => {
        sockets.delete(socket);
        other.destroy();
      });
      if (!frozen) {
        socket.pipe(other);
      }
    }
  });
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', resolve);
  });
  const dropAll = (): void => {
    for (const socket of sockets.keys()) {
      socket.destroy();
    }
  };
  const proxied = new URL(targetUrl);
  proxied.port = String((server.address() as net.AddressInfo).port);
  return {
    url: proxied.toString(),
    cut: () => {
      reachable = false;
      dropAll();
    },
    freeze: () => {
      frozen = true;
      for (const socket of sockets.keys()) {
        socket.unpipe();
        socket.pause();
      }
    },
    restore: () => {
      reachable = true;
      if (frozen) {
        frozen = false;
        for (const [socket, other] of sockets) {
          socket.pipe(other);
        }
      }
    },
    close: async () => {
      dropAll();
      await new Promise((resolve) => {
        server.close(resolve);
      });
    },
  };
}

export async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

export function domainEvent(
  orderId: string,
  eventType = 'dispatch.requested',
  ids: { eventId?: string; correlationId?: string } = {},
): string {
  const eventId = ids.eventId ?? randomUUID();
  return JSON.stringify({
    event_id: eventId,
    event_type: eventType,
    schema_version: 1,
    occurred_at: new Date().toISOString(),
    aggregate_id: orderId,
    correlation_id: ids.correlationId ?? eventId,
    causation_id: eventId,
    payload: { order_id: orderId },
  });
}
