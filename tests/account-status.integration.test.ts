import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import type { AuthRole } from '../src/shared/auth/types.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  postOffer,
  postOrder,
  postPing,
  postStatus,
  readMenuItemId,
  requireTestEnv,
  seedActors,
  type Actor,
  type SeededActors,
  type TempDatabase,
} from './helpers/integration.js';

/** G1-05: a token outlives deactivation, so writes must check the account itself. */
describe('deactivated and mismatched accounts', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: Express;
  let actors: SeededActors;
  let customer: Actor;
  let restaurant: Actor;
  let rider: Actor;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
    env = integrationEnv(database.url);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  beforeEach(async () => {
    actors = await seedActors(app, { riders: 2, customers: 2 });
    customer = actors.customers[0]!;
    restaurant = actors.restaurants[0]!;
    rider = actors.riders[0]!;
  });

  async function setActive(id: string, isActive: boolean): Promise<void> {
    await prisma.user.update({ where: { id }, data: { isActive } });
  }

  async function tokenFor(userId: string, role: AuthRole): Promise<Actor> {
    return { id: userId, token: await signAccessToken({ userId, role }, env, 600) };
  }

  async function createAdmin(): Promise<Actor> {
    const user = await prisma.user.create({ data: { role: 'ADMIN' } });
    return await tokenFor(user.id, 'ADMIN');
  }

  async function expectForbidden(pending: request.Test): Promise<void> {
    const response = await pending;
    expect(response.status).toBe(403);
    expect(response.body.error.code).toBe('FORBIDDEN');
  }

  async function offerFor(orderId: string) {
    await handleDispatchRequested({ prisma, redis, env, orderId });
    return await prisma.offer.findFirstOrThrow({ where: { orderId, status: 'PENDING' } });
  }

  /** Every row that a refused write could have touched. */
  async function snapshot(orderId: string) {
    return {
      order: await prisma.order.findUniqueOrThrow({ where: { id: orderId } }),
      offers: await prisma.offer.findMany({ where: { orderId } }),
      events: await prisma.orderEvent.count({ where: { orderId } }),
      outbox: await prisma.outboxEvent.count({ where: { aggregateId: orderId } }),
      orders: await prisma.order.count(),
    };
  }

  it('stops a deactivated customer creating, replaying and cancelling, then lets them back', async () => {
    const menuItemId = await readMenuItemId(app, restaurant.id);
    const key = randomUUID();
    const send = (idempotencyKey: string) =>
      postOrder(app, { customer, restaurantId: restaurant.id, menuItemId, key: idempotencyKey });
    const created = await send(key);
    expect(created.status).toBe(200);
    const before = await snapshot(created.body.id);

    await setActive(customer.id, false);
    await expectForbidden(send(randomUUID()));
    await expectForbidden(send(key));
    await expectForbidden(postStatus(app, customer, created.body.id, 'CANCELLED'));
    expect(await snapshot(created.body.id)).toEqual(before);

    await setActive(customer.id, true);
    expect((await send(key)).body.id).toBe(created.body.id);
    expect((await postStatus(app, customer, created.body.id, 'CANCELLED')).status).toBe(200);
  });

  it('stops a deactivated restaurant changing any status', async () => {
    const paid = await createOrderUntil(app, env, actors, 'PAID');
    const accepted = await createOrderUntil(app, env, actors, 'ACCEPTED');
    const before = [await snapshot(paid.id), await snapshot(accepted.id)];
    await setActive(restaurant.id, false);
    await expectForbidden(postStatus(app, restaurant, paid.id, 'ACCEPTED'));
    await expectForbidden(postStatus(app, restaurant, accepted.id, 'READY'));
    await expectForbidden(postStatus(app, restaurant, accepted.id, 'CANCELLED', 'closed'));
    expect([await snapshot(paid.id), await snapshot(accepted.id)]).toEqual(before);
  });

  it('hides a deactivated restaurant from ordering but still replays earlier orders', async () => {
    const menuItemId = await readMenuItemId(app, restaurant.id);
    const order = { customer, restaurantId: restaurant.id, menuItemId };
    const key = randomUUID();
    const created = await postOrder(app, { ...order, key });
    expect(created.status).toBe(200);
    const before = await snapshot(created.body.id);

    await setActive(restaurant.id, false);
    const row = await prisma.restaurant.findUniqueOrThrow({ where: { userId: restaurant.id } });
    expect(row.isActive).toBe(true);
    const menu = await request(app).get(`/api/restaurants/${restaurant.id}/menu`);
    expect([menu.status, menu.body.error.code]).toEqual([404, 'NOT_FOUND']);
    const refused = await postOrder(app, order);
    expect([refused.status, refused.body.error.code]).toEqual([404, 'NOT_FOUND']);

    const replay = await postOrder(app, { ...order, key });
    expect(replay.status).toBe(200);
    expect(replay.body).toEqual(created.body);
    const changed = await postOrder(app, { ...order, key, quantity: 2 });
    expect([changed.status, changed.body.error.code]).toEqual([409, 'IDEMPOTENCY_KEY_REUSED']);
    expect(await snapshot(created.body.id)).toEqual(before);
  });

  it('stops a deactivated rider pinging, answering offers, picking up and delivering', async () => {
    expect((await postPing(app, rider, actors.near)).status).toBe(200);
    const order = await createOrderUntil(app, env, actors, 'READY');
    const offer = await offerFor(order.id);
    expect(offer.riderId).toBe(rider.id);
    const pending = await snapshot(order.id);

    await setActive(rider.id, false);
    const ping = await postPing(app, rider, actors.near, 2);
    expect([ping.status, ping.body.error.code]).toEqual([404, 'NOT_FOUND']);
    await expectForbidden(postOffer(app, rider, offer.id, 'accept'));
    await expectForbidden(postOffer(app, rider, offer.id, 'reject'));
    expect(await snapshot(order.id)).toEqual(pending);

    await setActive(rider.id, true);
    expect((await postOffer(app, rider, offer.id, 'accept')).status).toBe(200);
    for (const status of ['PICKED_UP', 'DELIVERED']) {
      const before = await snapshot(order.id);
      await setActive(rider.id, false);
      await expectForbidden(postStatus(app, rider, order.id, status));
      expect(await snapshot(order.id)).toEqual(before);
      await setActive(rider.id, true);
      expect((await postStatus(app, rider, order.id, status)).status).toBe(200);
    }
  });

  it('stops a deactivated admin cancelling', async () => {
    const admin = await createAdmin();
    const order = await createOrderUntil(app, env, actors, 'PLACED');
    await setActive(admin.id, false);
    await expectForbidden(postStatus(app, admin, order.id, 'CANCELLED', 'ops'));
    await setActive(admin.id, true);
    expect((await postStatus(app, admin, order.id, 'CANCELLED', 'ops')).status).toBe(200);
  });

  it('refuses tokens for missing users and tokens whose role is not the stored role', async () => {
    const menuItemId = await readMenuItemId(app, restaurant.id);
    const order = await createOrderUntil(app, env, actors, 'PAID');
    const before = await snapshot(order.id);
    const create = (actor: Actor) =>
      postOrder(app, { customer: actor, restaurantId: restaurant.id, menuItemId });

    await expectForbidden(create(await tokenFor(randomUUID(), 'CUSTOMER')));
    await expectForbidden(create(await tokenFor(restaurant.id, 'CUSTOMER')));
    for (const id of [randomUUID(), customer.id, restaurant.id]) {
      const forged = await tokenFor(id, 'ADMIN');
      await expectForbidden(postStatus(app, forged, order.id, 'CANCELLED', 'forged'));
    }
    for (const id of [randomUUID(), customer.id]) {
      const forged = await tokenFor(id, 'RIDER');
      await expectForbidden(postOffer(app, forged, randomUUID(), 'accept'));
      await expectForbidden(postOffer(app, forged, randomUUID(), 'reject'));
      expect((await postPing(app, forged, actors.near)).status).toBe(404);
    }
    expect(await snapshot(order.id)).toEqual(before);
  });

  it('dispatches past a deactivated rider to the next nearest one', async () => {
    const [nearest, next] = actors.riders as [Actor, Actor];
    expect((await postPing(app, nearest, actors.near)).status).toBe(200);
    const further = { lat: actors.near.lat + 0.01, lng: actors.near.lng };
    expect((await postPing(app, next, further)).status).toBe(200);
    await setActive(nearest.id, false);

    const order = await createOrderUntil(app, env, actors, 'READY');
    expect((await offerFor(order.id)).riderId).toBe(next.id);
    const row = await prisma.rider.findUniqueOrThrow({ where: { userId: nearest.id } });
    expect([row.isActive, row.activeLoad]).toEqual([true, 0]);
  });
});
