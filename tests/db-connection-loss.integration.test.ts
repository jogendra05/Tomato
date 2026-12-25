import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  postOffer,
  postOrder,
  postPayment,
  postPing,
  postStatus,
  readMenuItemId,
  requireTestEnv,
  seedActors,
  waitFor,
  type TempDatabase,
} from './helpers/integration.js';

/** G1-07: losing the connection mid-request is a retryable 503 and leaves nothing half done. */
describe('database connection lost during a write', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let blocker: PrismaClient;
  let monitor: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: Express;

  beforeAll(async () => {
    database = await createTempDatabase();
    const connect = () => new PrismaClient({ datasources: { db: { url: database.url } }, log: [] });
    prisma = connect();
    blocker = connect();
    monitor = connect();
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
    env = integrationEnv(database.url);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await Promise.all([prisma, blocker, monitor].map((client) => client?.$disconnect()));
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  /** Sends the request while `lockSql` is held, then kills the backend that waits for the lock. */
  async function killWhileBlocked(
    lockSql: string,
    waitingQuery: RegExp,
    send: () => request.Test,
  ): Promise<request.Response> {
    return await blocker.$transaction(
      async (tx) => {
        await tx.$executeRawUnsafe(lockSql);
        const pending = send().then((response) => response);
        const victim = await waitFor('the request to block on the lock', async () => {
          const rows = await monitor.$queryRaw<Array<{ pid: number; query: string }>>`
            SELECT pid, query FROM pg_stat_activity
            WHERE datname = current_database() AND wait_event_type = 'Lock'
          `;
          return rows[0];
        });
        expect(victim.query).toMatch(waitingQuery);
        await monitor.$queryRaw`SELECT pg_terminate_backend(${victim.pid}::int)`;
        return await pending;
      },
      { timeout: 30_000 },
    );
  }

  function expectUnavailable(response: request.Response): void {
    expect([response.status, response.body.error.code]).toEqual([503, 'DEPENDENCY_UNAVAILABLE']);
    expect(JSON.stringify(response.body)).not.toMatch(/57P01|terminating|Postgres|prisma/i);
  }

  async function snapshot(orderId: string) {
    return {
      order: await monitor.order.findUniqueOrThrow({
        where: { id: orderId },
        include: { payment: true, offers: true },
      }),
      events: await monitor.orderEvent.count({ where: { orderId } }),
      outbox: await monitor.outboxEvent.count({ where: { aggregateId: orderId } }),
      webhookEvents: await monitor.paymentWebhookEvent.count(),
      riders: await monitor.rider.findMany({ orderBy: { userId: 'asc' } }),
    };
  }

  const lockOrder = (id: string) => `SELECT 1 FROM orders WHERE id = '${id}' FOR UPDATE`;
  const ROW_LOCK = /SELECT [^;]*FROM orders [^;]*FOR UPDATE/;

  it('order status waiting on the row lock', async () => {
    const actors = await seedActors(app);
    const order = await createOrderUntil(app, env, actors, 'PAID');
    const before = await snapshot(order.id);
    const accept = () => postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED');
    expectUnavailable(await killWhileBlocked(lockOrder(order.id), ROW_LOCK, accept));
    expect(await snapshot(order.id)).toEqual(before);
    expect((await accept()).status).toBe(200);
  });

  it('payment webhook waiting on the row lock, whose event ID stays usable', async () => {
    const actors = await seedActors(app);
    const order = await createOrderUntil(app, env, actors, 'PLACED');
    const before = await snapshot(order.id);
    const eventId = `evt_${randomUUID()}`;
    const pay = () => postPayment(app, env.WEBHOOK_SECRET, order, eventId);
    expectUnavailable(await killWhileBlocked(lockOrder(order.id), ROW_LOCK, pay));
    expect(await snapshot(order.id)).toEqual(before);
    expect((await pay()).status).toBe(200);
    expect((await pay()).status).toBe(409);
  });

  it.each(['accept', 'reject'] as const)('offer %s waiting on the row lock', async (action) => {
    const actors = await seedActors(app);
    const rider = actors.riders[0]!;
    expect((await postPing(app, rider, actors.near)).status).toBe(200);
    const order = await createOrderUntil(app, env, actors, 'READY');
    await handleDispatchRequested({ prisma, redis, env, orderId: order.id });
    const offer = await monitor.offer.findFirstOrThrow({ where: { orderId: order.id } });
    const before = await snapshot(order.id);
    const answer = () => postOffer(app, rider, offer.id, action);
    expectUnavailable(await killWhileBlocked(lockOrder(order.id), ROW_LOCK, answer));
    expect(await snapshot(order.id)).toEqual(before);
    expect((await answer()).status).toBe(200);
  });

  it('order status during a model write', async () => {
    const actors = await seedActors(app);
    const order = await createOrderUntil(app, env, actors, 'PAID');
    const before = await snapshot(order.id);
    const accept = () => postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED');
    expectUnavailable(
      await killWhileBlocked('LOCK TABLE order_events IN EXCLUSIVE MODE', /order_events/, accept),
    );
    expect(await snapshot(order.id)).toEqual(before);
    expect((await accept()).status).toBe(200);
  });

  it('order creation during a model write, retried with the same key', async () => {
    const actors = await seedActors(app);
    const restaurantId = actors.restaurants[0]!.id;
    const menuItemId = await readMenuItemId(app, restaurantId);
    const customer = actors.customers[0]!;
    const key = randomUUID();
    const create = () => postOrder(app, { customer, restaurantId, menuItemId, key });
    const ownOrders = () => monitor.order.count({ where: { customerId: customer.id } });

    expectUnavailable(
      await killWhileBlocked('LOCK TABLE payments IN EXCLUSIVE MODE', /payments/, create),
    );
    expect(await ownOrders()).toBe(0);
    expect(await monitor.idempotencyRecord.count({ where: { idempotencyKey: key } })).toBe(0);
    expect((await create()).status).toBe(200);
    expect(await ownOrders()).toBe(1);
  });

  it('keeps 500 for a genuine SQL error in raw and model queries', async () => {
    const actors = await seedActors(app);
    const order = await createOrderUntil(app, env, actors, 'PAID');
    const accept = () => postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED');
    const breakages = [
      ['orders', 'accepted_at'],
      ['order_events', 'sequence'],
    ] as const;
    for (const [table, column] of breakages) {
      await monitor.$executeRawUnsafe(`ALTER TABLE ${table} RENAME COLUMN ${column} TO broken`);
      const response = await accept();
      expect([response.status, response.body.error.code]).toEqual([500, 'INTERNAL_ERROR']);
      await monitor.$executeRawUnsafe(`ALTER TABLE ${table} RENAME COLUMN broken TO ${column}`);
    }
    await monitor.$executeRawUnsafe('ALTER TABLE offers RENAME COLUMN expires_at TO broken');
    const rider = actors.riders[0]!;
    const raw = await request(app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect([raw.status, raw.body.error.code]).toEqual([500, 'INTERNAL_ERROR']);
    await monitor.$executeRawUnsafe('ALTER TABLE offers RENAME COLUMN broken TO expires_at');
    expect((await accept()).status).toBe(200);
  });
});
