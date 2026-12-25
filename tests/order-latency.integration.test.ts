import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import {
  createTempDatabase,
  integrationEnv,
  postOrder,
  postPayment,
  postStatus,
  readMenuItemId,
  seedActors,
  startLatencyProxy,
  type LatencyProxy,
  type OrderBody,
  type SeededActors,
  type TempDatabase,
} from './helpers/integration.js';

const ROUND_TRIP_MS = 20;
const BURST = 100;
const API_POOL_SIZE = 5;

/** G1-04: a burst must queue on the small pool of a remote database, not fail. */
describe('order bursts with a slow database', () => {
  let database: TempDatabase;
  let proxy: LatencyProxy;
  let direct: PrismaClient;
  let slow: PrismaClient;
  let env: Env;
  let app: Express;
  let actors: SeededActors;
  let menuItemId: string;

  beforeAll(async () => {
    database = await createTempDatabase();
    proxy = await startLatencyProxy(database.url, ROUND_TRIP_MS);
    direct = new PrismaClient({ datasources: { db: { url: database.url } } });
    const slowUrl = new URL(proxy.url);
    slowUrl.searchParams.set('connection_limit', String(API_POOL_SIZE));
    slow = new PrismaClient({ datasources: { db: { url: slowUrl.toString() } } });
    env = integrationEnv(database.url);
    app = createApp({ env, prisma: slow });
    actors = await seedActors(createApp({ env, prisma: direct }), { customers: 10 });
    menuItemId = await readMenuItemId(app, actors.restaurants[0]!.id);
  }, 60_000);

  afterAll(async () => {
    await slow?.$disconnect();
    await direct?.$disconnect();
    await proxy?.close();
    await database?.drop();
  }, 30_000);

  async function counts() {
    return {
      orders: await direct.order.count(),
      items: await direct.orderItem.count(),
      payments: await direct.payment.count(),
      keys: await direct.idempotencyRecord.count(),
      events: await direct.orderEvent.count(),
      outbox: await direct.outboxEvent.count(),
    };
  }

  it('really adds the configured round trip', async () => {
    await slow.$queryRaw`SELECT 1`;
    const started = performance.now();
    for (let index = 0; index < 5; index += 1) {
      await slow.$queryRaw`SELECT 1`;
    }
    expect((performance.now() - started) / 5).toBeGreaterThanOrEqual(ROUND_TRIP_MS * 0.9);
  });

  it('accepts 100 concurrent orders over a 5-connection pool with complete rows', async () => {
    const before = await counts();
    const responses = await Promise.all(
      Array.from({ length: BURST }, (_, index) =>
        postOrder(app, {
          customer: actors.customers[index % actors.customers.length]!,
          restaurantId: actors.restaurants[0]!.id,
          menuItemId,
          key: `burst-${index}`,
        }),
      ),
    );

    const statuses = responses.map((response) => response.status);
    expect(statuses.filter((status) => status !== 200)).toEqual([]);
    expect(new Set(responses.map((response) => response.body.id as string)).size).toBe(BURST);

    const after = await counts();
    for (const table of Object.keys(before) as Array<keyof typeof before>) {
      expect([table, after[table] - before[table]]).toEqual([table, BURST]);
    }
    const events = await direct.orderEvent.findMany({ select: { sequence: true } });
    expect(events.every((event) => event.sequence === 1)).toBe(true);
  }, 60_000);

  it('creates one order for concurrent duplicates and returns the same body to each', async () => {
    const before = await counts();
    const customer = actors.customers[0]!;
    const send = () =>
      postOrder(app, {
        customer,
        restaurantId: actors.restaurants[0]!.id,
        menuItemId,
        key: 'same-key',
        quantity: 3,
      });
    const responses = await Promise.all(Array.from({ length: 30 }, send));
    expect(responses.map((response) => response.status)).toEqual(Array(30).fill(200));

    const after = await counts();
    for (const table of Object.keys(before) as Array<keyof typeof before>) {
      expect([table, after[table] - before[table]]).toEqual([table, 1]);
    }

    const first = responses[0]!.body as OrderBody;
    for (const response of responses) {
      expect(response.body).toEqual(first);
    }
    expect((await send()).body).toEqual(first);
    const read = await request(app)
      .get(`/api/orders/${first.id}`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect(read.body).toEqual(first);
  }, 60_000);

  it('returns the same item order from create, replay and read for a multi-item order', async () => {
    const customer = actors.customers[1]!;
    const items = await direct.menuItem.findMany({
      where: { restaurantId: actors.restaurants[0]!.id },
      orderBy: { name: 'desc' },
    });
    const send = () =>
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customer.token}`)
        .set('Idempotency-Key', 'multi-item')
        .send({
          restaurant_id: actors.restaurants[0]!.id,
          items: items.map((item, index) => ({ menu_item_id: item.id, quantity: index + 1 })),
          delivery_address: { line1: 'Many Road', lat: 1, lng: 1 },
        });
    const created = await send();
    expect(created.status).toBe(200);
    expect(created.body.items).toHaveLength(items.length);
    expect(created.body.total).toBe(
      items.reduce((sum, item, index) => sum + item.pricePaise * (index + 1), 0),
    );
    expect((await send()).body).toEqual(created.body);
    const read = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect(read.body).toEqual(created.body);
  });

  it('pays and accepts a burst of orders', async () => {
    const orders = await direct.order.findMany({ where: { status: 'PLACED' }, take: 50 });
    expect(orders).toHaveLength(50);
    const paid = await Promise.all(
      orders.map((order) =>
        postPayment(app, env.WEBHOOK_SECRET, { id: order.id, total: order.totalPaise }),
      ),
    );
    expect(paid.filter((response) => response.status !== 200)).toEqual([]);
    const accepted = await Promise.all(
      orders.map((order) => postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED')),
    );
    expect(accepted.filter((response) => response.status !== 200)).toEqual([]);
  }, 60_000);
});
