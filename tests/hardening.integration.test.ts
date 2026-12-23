import { createHmac } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { createEvalActors } from '../src/modules/actors/eval-actors.service.js';
import { POSTGRES_INT4_MAX } from '../src/modules/orders/order.service.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { REDIS_GEO_MAX_LATITUDE, REDIS_GEO_MIN_LATITUDE } from '../src/shared/geo/coordinates.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const describeIntegration = databaseUrl ? describe : describe.skip;

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

describeIntegration('pre-M5 hardening integration', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  const createdRiderIds: string[] = [];

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
  });

  afterAll(async () => {
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
  });

  function makeApp(overrides: Record<string, string> = {}) {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      EVAL_ACTORS_ENABLED: 'true',
      ...overrides,
    });
    return { env, app: createApp({ env, prisma, redis }) };
  }

  it('creates a realistic 100/5/20 evaluator batch with persisted rows and seeded menus', async () => {
    const { app } = makeApp();
    const started = Date.now();
    const response = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 100,
        restaurants: 5,
        customers: 20,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    const elapsedMs = Date.now() - started;

    expect(response.status).toBe(200);
    expect(Object.keys(response.body).sort()).toEqual(['customers', 'restaurants', 'riders']);
    expect(response.body.riders).toHaveLength(100);
    expect(response.body.restaurants).toHaveLength(5);
    expect(response.body.customers).toHaveLength(20);
    expect(elapsedMs).toBeLessThan(15_000);

    const riderIds = response.body.riders.map((rider: { id: string }) => rider.id);
    const restaurantIds = response.body.restaurants.map(
      (restaurant: { id: string }) => restaurant.id,
    );
    const customerIds = response.body.customers.map((customer: { id: string }) => customer.id);
    createdRiderIds.push(...riderIds);

    expect(await prisma.user.count({ where: { id: { in: riderIds }, role: 'RIDER' } })).toBe(100);
    expect(await prisma.rider.count({ where: { userId: { in: riderIds }, capacity: 2 } })).toBe(
      100,
    );
    expect(await prisma.restaurant.count({ where: { userId: { in: restaurantIds } } })).toBe(5);
    expect(await prisma.customer.count({ where: { userId: { in: customerIds } } })).toBe(20);

    for (const restaurantId of restaurantIds) {
      const menu = await prisma.menuItem.findMany({ where: { restaurantId } });
      expect(menu.map((item) => item.name).sort()).toEqual(['Demo Snack', 'Demo Veg Meal']);
    }

    const restaurants = await prisma.restaurant.findMany({
      where: { userId: { in: restaurantIds } },
    });
    const first = restaurants.find((restaurant) => restaurant.userId === restaurantIds[0]);
    expect(first?.lat).toBeCloseTo(19.076);
    expect(first?.lng).toBeCloseTo(72.8777);
  }, 20_000);

  it('creates the configured max rider batch of 500', async () => {
    const { app } = makeApp();
    const started = Date.now();
    const response = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 500,
        restaurants: 0,
        customers: 0,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 4,
      });
    const elapsedMs = Date.now() - started;

    expect(response.status).toBe(200);
    expect(response.body.riders).toHaveLength(500);
    expect(response.body.restaurants).toEqual([]);
    expect(response.body.customers).toEqual([]);
    expect(elapsedMs).toBeLessThan(15_000);

    const riderIds = response.body.riders.map((rider: { id: string }) => rider.id);
    createdRiderIds.push(...riderIds);
    expect(new Set(riderIds).size).toBe(500);
    expect(await prisma.rider.count({ where: { userId: { in: riderIds } } })).toBe(500);
  }, 20_000);

  it('lets two concurrent evaluator creates succeed with distinct IDs', async () => {
    const { app } = makeApp();
    const body = {
      riders: 3,
      restaurants: 1,
      customers: 2,
      near: { lat: 19.076, lng: 72.8777 },
      rider_capacity: 2,
    };

    const [first, second] = await Promise.all([
      request(app).post('/api/eval/actors').send(body),
      request(app).post('/api/eval/actors').send(body),
    ]);

    expect(first.status).toBe(200);
    expect(second.status).toBe(200);
    const firstIds = [
      ...first.body.riders.map((actor: { id: string }) => actor.id),
      ...first.body.restaurants.map((actor: { id: string }) => actor.id),
      ...first.body.customers.map((actor: { id: string }) => actor.id),
    ];
    const secondIds = [
      ...second.body.riders.map((actor: { id: string }) => actor.id),
      ...second.body.restaurants.map((actor: { id: string }) => actor.id),
      ...second.body.customers.map((actor: { id: string }) => actor.id),
    ];
    createdRiderIds.push(
      ...first.body.riders.map((actor: { id: string }) => actor.id),
      ...second.body.riders.map((actor: { id: string }) => actor.id),
    );
    expect(firstIds.filter((id) => secondIds.includes(id))).toEqual([]);
  });

  it('rolls back actor rows when creation fails mid-transaction', async () => {
    const { env } = makeApp();
    const capturedUserIds: string[] = [];
    let interceptedTransactionalCreateMany = 0;
    const failingPrisma = prisma.$extends({
      query: {
        user: {
          async createMany({ args, query }) {
            const rows = Array.isArray(args.data) ? args.data : [args.data];
            for (const row of rows) {
              if (row && typeof row === 'object' && 'id' in row && typeof row.id === 'string') {
                capturedUserIds.push(row.id);
              }
            }
            return query(args);
          },
        },
        menuItem: {
          async createMany() {
            interceptedTransactionalCreateMany += 1;
            throw new Error('forced menu insert failure');
          },
        },
      },
    }) as unknown as PrismaClient;

    await expect(
      createEvalActors(failingPrisma, env, {
        riders: 2,
        restaurants: 2,
        customers: 2,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      }),
    ).rejects.toMatchObject({ statusCode: 500, code: 'INTERNAL_ERROR' });

    expect(interceptedTransactionalCreateMany).toBe(1);
    expect(capturedUserIds).toHaveLength(6);
    expect(await prisma.user.count({ where: { id: { in: capturedUserIds } } })).toBe(0);
    expect(await prisma.rider.count({ where: { userId: { in: capturedUserIds } } })).toBe(0);
    expect(await prisma.restaurant.count({ where: { userId: { in: capturedUserIds } } })).toBe(0);
    expect(await prisma.customer.count({ where: { userId: { in: capturedUserIds } } })).toBe(0);
    expect(await prisma.menuItem.count({ where: { restaurantId: { in: capturedUserIds } } })).toBe(
      0,
    );
  });

  it('persists generated restaurant coordinates inside Redis GEO bounds for extreme near values', async () => {
    const { app } = makeApp();
    const response = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 0,
        restaurants: 25,
        customers: 0,
        near: { lat: 90, lng: 180 },
        rider_capacity: 2,
      });
    expect(response.status).toBe(200);
    const restaurantIds = response.body.restaurants.map(
      (restaurant: { id: string }) => restaurant.id,
    );
    const restaurants = await prisma.restaurant.findMany({
      where: { userId: { in: restaurantIds } },
    });
    expect(restaurants).toHaveLength(25);
    const unique = new Set(restaurants.map((restaurant) => `${restaurant.lat},${restaurant.lng}`));
    expect(unique.size).toBeGreaterThan(1);
    for (const restaurant of restaurants) {
      expect(restaurant.lat).toBeGreaterThanOrEqual(REDIS_GEO_MIN_LATITUDE);
      expect(restaurant.lat).toBeLessThanOrEqual(REDIS_GEO_MAX_LATITUDE);
      expect(restaurant.lng).toBeGreaterThanOrEqual(-180);
      expect(restaurant.lng).toBeLessThanOrEqual(180);
    }
  }, 20_000);

  it('hides order status from foreign customers and unassigned riders', async () => {
    const { app } = makeApp();
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: 2,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    createdRiderIds.push(actors.body.riders[0].id as string);
    const restaurantId = actors.body.restaurants[0].id as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${actors.body.customers[0].token}`)
      .set('Idempotency-Key', `harden-bola-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });
    expect(created.status).toBe(200);

    const foreignSkip = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${actors.body.customers[1].token}`)
      .send({ status: 'READY' });
    const foreignAccept = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${actors.body.customers[1].token}`)
      .send({ status: 'ACCEPTED' });
    const riderSkip = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${actors.body.riders[0].token}`)
      .send({ status: 'READY' });
    const riderAccept = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${actors.body.riders[0].token}`)
      .send({ status: 'ACCEPTED' });

    for (const response of [foreignSkip, foreignAccept, riderSkip, riderAccept]) {
      expect(response.status).toBe(403);
      expect(response.body.error.code).toBe('FORBIDDEN');
      expect(JSON.stringify(response.body)).not.toMatch(/PLACED/);
    }

    const ownerSkip = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${actors.body.restaurants[0].token}`)
      .send({ status: 'READY' });
    expect(ownerSkip.status).toBe(409);
    expect(ownerSkip.body.error.code).toBe('INVALID_ORDER_TRANSITION');
  });

  it('rejects Redis-out-of-range latitudes with 422 and still accepts GEO bounds', async () => {
    const { app } = makeApp();
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 0,
        customers: 0,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    const riderId = actors.body.riders[0].id as string;
    const token = actors.body.riders[0].token as string;
    createdRiderIds.push(riderId);

    for (const lat of [90, -90, 85.05112879]) {
      const rejected = await request(app)
        .post(`/api/riders/${riderId}/location`)
        .set('Authorization', `Bearer ${token}`)
        .send({ lat, lng: 72.8777, sequence: 1 });
      expect(rejected.status).toBe(422);
      expect(rejected.body.error.code).toBe('VALIDATION_ERROR');
    }

    const accepted = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 85.05112878, lng: 180, sequence: 1 });
    expect(accepted.status).toBe(200);
    expect(accepted.body.accepted).toBe(true);

    const stale = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: -180, sequence: 1 });
    expect(stale.status).toBe(409);
    expect(stale.body.error.code).toBe('STALE_LOCATION_UPDATE');

    const west = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: -85.05112878, lng: -180, sequence: 2 });
    expect(west.status).toBe(200);
  });

  it('accepts INT4 max totals and rejects overflow without changing demo-menu totals', async () => {
    const { app } = makeApp();
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 0,
        restaurants: 1,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    const restaurantId = actors.body.restaurants[0].id as string;
    const customerToken = actors.body.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');

    const demo = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `harden-demo-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 2 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });
    expect(demo.status).toBe(200);
    expect(demo.body.total).toBe(39800);

    const boundaryItem = await prisma.menuItem.create({
      data: {
        restaurantId,
        name: `Boundary ${Date.now()}`,
        pricePaise: POSTGRES_INT4_MAX,
        isAvailable: true,
      },
    });

    const accepted = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `harden-int4-ok-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: boundaryItem.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });
    expect(accepted.status).toBe(200);
    expect(accepted.body.total).toBe(POSTGRES_INT4_MAX);

    const overflow = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `harden-int4-overflow-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: boundaryItem.id, quantity: 2 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });
    expect(overflow.status).toBe(422);
    expect(overflow.body.error.code).toBe('VALIDATION_ERROR');
    expect(JSON.stringify(overflow.body)).not.toMatch(/INT4|Prisma|stack/i);

    await prisma.menuItem.update({
      where: { id: boundaryItem.id },
      data: { isAvailable: false },
    });
  });

  it('handles concurrent READY updates and duplicate webhook delivery', async () => {
    const { env, app } = makeApp();
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 0,
        restaurants: 1,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    const restaurantId = actors.body.restaurants[0].id as string;
    const customerToken = actors.body.customers[0].token as string;
    const restaurantToken = actors.body.restaurants[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `harden-race-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    const webhookBody = JSON.stringify({
      id: `evt_harden_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: created.body.total },
    });
    const signature = signWebhook(env.WEBHOOK_SECRET, webhookBody);
    const [payA, payB] = await Promise.all([
      request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', signature)
        .send(webhookBody),
      request(app)
        .post('/api/payments/webhook')
        .set('Content-Type', 'application/json')
        .set('X-Signature', signature)
        .send(webhookBody),
    ]);
    const payStatuses = [payA.status, payB.status].sort();
    expect(payStatuses).toEqual([200, 409]);

    const accepted = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'ACCEPTED' });
    expect(accepted.status).toBe(200);

    const [readyA, readyB] = await Promise.all([
      request(app)
        .post(`/api/orders/${created.body.id}/status`)
        .set('Authorization', `Bearer ${restaurantToken}`)
        .send({ status: 'READY' }),
      request(app)
        .post(`/api/orders/${created.body.id}/status`)
        .set('Authorization', `Bearer ${restaurantToken}`)
        .send({ status: 'READY' }),
    ]);
    expect(readyA.status).toBe(200);
    expect(readyB.status).toBe(200);
    const dispatchEvents = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'dispatch.requested' },
    });
    expect(dispatchEvents).toHaveLength(1);
  });
});
