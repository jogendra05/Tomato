import { execFile } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import net from 'node:net';
import path from 'node:path';
import { promisify } from 'node:util';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import request from 'supertest';
import { expect } from 'vitest';
import { parseEnv, type Env } from '../../src/config/env.js';
import { repoRoot } from './process.js';
import { VALID_ENV } from './valid-env.js';

const run = promisify(execFile);

export type Actor = { id: string; token: string };

export type SeededActors = {
  near: { lat: number; lng: number };
  riders: Actor[];
  restaurants: Actor[];
  customers: Actor[];
};

export type OrderBody = {
  id: string;
  status: string;
  total: number;
  payment_status: string;
  dispatch_status: string;
  refund_required: boolean;
  assigned_rider_id: string | null;
  [key: string]: unknown;
};

export function requireTestEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is required for this test`);
  }
  return value;
}

export type TempDatabase = { url: string; drop: () => Promise<void> };

/**
 * A freshly migrated database on the test server. Tests that count rows, leave outbox work behind
 * or alter tables use one, so they neither see nor disturb the data of other files.
 */
export async function createTempDatabase(): Promise<TempDatabase> {
  const adminUrl = requireTestEnv('TOMATO_TEST_DATABASE_URL');
  const name = `tomato_t_${randomUUID().replaceAll('-', '')}`;
  const admin = new PrismaClient({ datasources: { db: { url: adminUrl } }, log: [] });
  const url = new URL(adminUrl);
  url.pathname = `/${name}`;
  const drop = async (): Promise<void> => {
    try {
      await admin.$executeRawUnsafe(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
    } finally {
      await admin.$disconnect();
    }
  };

  await admin.$executeRawUnsafe(`CREATE DATABASE "${name}"`);
  try {
    await run(
      process.execPath,
      [path.join(repoRoot, 'node_modules/prisma/build/index.js'), 'migrate', 'deploy'],
      {
        cwd: repoRoot,
        env: { ...process.env, DATABASE_URL: url.toString(), DIRECT_URL: url.toString() },
      },
    );
  } catch (error: unknown) {
    await drop();
    throw error;
  }
  return { url: url.toString(), drop };
}

export function integrationEnv(databaseUrl: string, overrides: NodeJS.ProcessEnv = {}): Env {
  return parseEnv({
    ...VALID_ENV,
    DATABASE_URL: databaseUrl,
    DIRECT_URL: databaseUrl,
    REDIS_URL: requireTestEnv('TOMATO_TEST_REDIS_URL'),
    EVAL_ACTORS_ENABLED: 'true',
    ...overrides,
  });
}

export function signWebhook(
  secret: string,
  rawBody: string,
  timestamp = Math.floor(Date.now() / 1000),
): string {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

/** Random mid-ocean spot, so riders left in Redis by other tests are never candidates. */
export function uniqueNear(): { lat: number; lng: number } {
  return { lat: -40 + Math.random() * 30, lng: -170 + Math.random() * 60 };
}

export async function seedActors(
  app: Express,
  counts: { riders?: number; restaurants?: number; customers?: number; capacity?: number } = {},
): Promise<SeededActors> {
  const near = uniqueNear();
  const response = await request(app)
    .post('/api/eval/actors')
    .send({
      riders: counts.riders ?? 1,
      restaurants: counts.restaurants ?? 1,
      customers: counts.customers ?? 1,
      near,
      rider_capacity: counts.capacity ?? 1,
    });
  expect(response.status).toBe(200);
  return { near, ...(response.body as Omit<SeededActors, 'near'>) };
}

export async function readMenuItemId(app: Express, restaurantId: string): Promise<string> {
  const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
  expect(menu.status).toBe(200);
  return (menu.body.items as Array<{ id: string }>)[0]!.id;
}

export function postOrder(
  app: Express,
  options: {
    customer: Actor;
    restaurantId: string;
    menuItemId: string;
    key?: string;
    line1?: string;
    quantity?: number;
  },
): request.Test {
  return request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${options.customer.token}`)
    .set('Idempotency-Key', options.key ?? randomUUID())
    .send({
      restaurant_id: options.restaurantId,
      items: [{ menu_item_id: options.menuItemId, quantity: options.quantity ?? 1 }],
      delivery_address: { line1: options.line1 ?? 'Test Road', lat: 19.07, lng: 72.87 },
    });
}

export function postPayment(
  app: Express,
  secret: string,
  order: { id: string; total: number },
  eventId = `evt_${randomUUID()}`,
): request.Test {
  const body = JSON.stringify({
    id: eventId,
    type: 'payment.succeeded',
    data: { order_id: order.id, amount: order.total },
  });
  return request(app)
    .post('/api/payments/webhook')
    .set('Content-Type', 'application/json')
    .set('X-Signature', signWebhook(secret, body))
    .send(body);
}

export function postStatus(
  app: Express,
  actor: Actor,
  orderId: string,
  status: string,
  reason?: string,
): request.Test {
  return request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${actor.token}`)
    .send(reason === undefined ? { status } : { status, reason });
}

export function postPing(
  app: Express,
  rider: Actor,
  position: { lat: number; lng: number },
  sequence = 1,
): request.Test {
  return request(app)
    .post(`/api/riders/${rider.id}/location`)
    .set('Authorization', `Bearer ${rider.token}`)
    .send({ ...position, sequence });
}

export function postOffer(
  app: Express,
  rider: Actor,
  offerId: string,
  action: 'accept' | 'reject',
): request.Test {
  return request(app)
    .post(`/api/riders/${rider.id}/offers/${offerId}/${action}`)
    .set('Authorization', `Bearer ${rider.token}`);
}

/** Creates an order over HTTP and moves it as far as `until`. */
export async function createOrderUntil(
  app: Express,
  env: Env,
  actors: SeededActors,
  until: 'PLACED' | 'PAID' | 'ACCEPTED' | 'READY',
): Promise<OrderBody> {
  const restaurant = actors.restaurants[0]!;
  const created = await postOrder(app, {
    customer: actors.customers[0]!,
    restaurantId: restaurant.id,
    menuItemId: await readMenuItemId(app, restaurant.id),
  });
  expect(created.status).toBe(200);
  const order = created.body as OrderBody;
  if (until === 'PLACED') {
    return order;
  }
  expect((await postPayment(app, env.WEBHOOK_SECRET, order)).status).toBe(200);
  if (until === 'PAID') {
    return order;
  }
  expect((await postStatus(app, restaurant, order.id, 'ACCEPTED')).status).toBe(200);
  if (until === 'ACCEPTED') {
    return order;
  }
  expect((await postStatus(app, restaurant, order.id, 'READY')).status).toBe(200);
  return order;
}

export async function waitFor<T>(
  description: string,
  probe: () => Promise<T | undefined | false>,
  timeoutMs = 20_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await probe();
    if (value !== undefined && value !== false) {
      return value;
    }
    await new Promise((resolve) => {
      setTimeout(resolve, 50);
    });
  }
  throw new Error(`Timed out waiting for ${description}`);
}

export type LatencyProxy = { url: string; close: () => Promise<void> };

/** TCP proxy in front of a database URL that delays each direction by half of `roundTripMs`. */
export async function startLatencyProxy(
  databaseUrl: string,
  roundTripMs: number,
): Promise<LatencyProxy> {
  const target = new URL(databaseUrl);
  const sockets = new Set<net.Socket>();

  const forward = (from: net.Socket, to: net.Socket): void => {
    from.on('data', (chunk: Buffer) => {
      setTimeout(() => {
        if (to.writable) {
          to.write(chunk);
        }
      }, roundTripMs / 2);
    });
    from.on('close', () => {
      setTimeout(() => {
        to.end();
      }, roundTripMs / 2);
    });
    from.on('error', () => {
      to.destroy();
    });
  };

  const server = net.createServer((client) => {
    const upstream = net.connect(Number(target.port || 5432), target.hostname);
    for (const socket of [client, upstream]) {
      socket.setNoDelay(true);
      sockets.add(socket);
      socket.on('close', () => sockets.delete(socket));
    }
    forward(client, upstream);
    forward(upstream, client);
  });
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', resolve);
  });

  const proxied = new URL(databaseUrl);
  proxied.hostname = '127.0.0.1';
  proxied.port = String((server.address() as net.AddressInfo).port);
  return {
    url: proxied.toString(),
    close: async () => {
      for (const socket of sockets) {
        socket.destroy();
      }
      await new Promise((resolve) => {
        server.close(resolve);
      });
    },
  };
}
