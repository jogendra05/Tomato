import { createHmac, randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv, type Env } from '../src/config/env.js';
import { RIDER_LAST_SEEN_KEY } from '../src/infrastructure/redis/location-keys.js';
import { createMockSupportProvider } from '../src/modules/support/provider.js';
import { resetSupportConcurrencyForTests } from '../src/modules/support/support.service.js';
import { executeSupportTool } from '../src/modules/support/tools.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const describeIntegration = databaseUrl ? describe : describe.skip;

type Actor = { id: string; token: string };

describeIntegration('M8 AI customer support', () => {
  let prisma: PrismaClient;
  let redis: Redis;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
  });

  afterEach(() => {
    resetSupportConcurrencyForTests();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    redis.disconnect();
  });

  function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
    const digest = createHmac('sha256', secret)
      .update(`${timestamp}.`)
      .update(rawBody)
      .digest('hex');
    return `t=${timestamp},v1=${digest}`;
  }

  async function adminToken(env: Env): Promise<string> {
    const adminId = randomUUID();
    await prisma.user.create({ data: { id: adminId, role: 'ADMIN' } });
    return await signAccessToken({ userId: adminId, role: 'ADMIN' }, env, env.JWT_TTL_SECONDS);
  }

  function testEnv(overrides: Record<string, string> = {}): Env {
    return parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      EVAL_ACTORS_ENABLED: 'true',
      AI_ENABLED: 'false',
      ...overrides,
    });
  }

  async function seed(env: Env) {
    const app = createApp({ env, prisma, redis });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: 2,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 1,
      });
    expect(actors.status).toBe(200);
    return {
      app,
      restaurant: (actors.body.restaurants as Actor[])[0]!,
      customer: (actors.body.customers as Actor[])[0]!,
      otherCustomer: (actors.body.customers as Actor[])[1]!,
      rider: (actors.body.riders as Actor[])[0]!,
    };
  }

  async function createOrder(
    app: ReturnType<typeof createApp>,
    seeded: Awaited<ReturnType<typeof seed>>,
  ) {
    const menu = await request(app).get(`/api/restaurants/${seeded.restaurant.id}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .set('Idempotency-Key', `m8-${randomUUID()}`)
      .send({
        restaurant_id: seeded.restaurant.id,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'M8 Road', lat: 19.076, lng: 72.8777 },
      });
    expect(created.status).toBe(200);
    return created.body.id as string;
  }

  it('answers with tool facts when AI is disabled', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const response = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.order_id).toBe(orderId);
    expect(response.body.facts.status).toBe('PLACED');
    expect(response.body.answer).toContain('PLACED');
    expect(response.body.delay.reason_code).toBeDefined();
  });

  it('denies another customer and a rider', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const foreign = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.otherCustomer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(foreign.status).toBe(403);
    const rider = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.rider.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(rider.status).toBe(403);
  });

  it('does not let a mock provider invent order status', async () => {
    const env = testEnv({ AI_ENABLED: 'true', AI_PROVIDER: 'mock' });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({
        answer: 'Your order is DELIVERED and the rider is at the door.',
      }),
    });
    const response = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.status).toBe('PLACED');
    expect(response.body.answer).not.toContain('DELIVERED');
    expect(response.body.answer).toContain('PLACED');
  });

  it('falls back when the mock provider times out', async () => {
    const env = testEnv({ AI_ENABLED: 'true', AI_PROVIDER: 'mock', AI_TIMEOUT_MS: '50' });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({ delayMs: 500 }),
    });
    const response = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.status).toBe('PLACED');
    expect(response.body.answer).toContain('PLACED');
  });

  it('lists delay assessments for admin only', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Why is it late?' });

    const adminId = randomUUID();
    await prisma.user.create({ data: { id: adminId, role: 'ADMIN' } });
    const adminToken = await signAccessToken(
      { userId: adminId, role: 'ADMIN' },
      env,
      env.JWT_TTL_SECONDS,
    );

    const denied = await request(seeded.app)
      .get('/api/ops/delays')
      .set('Authorization', `Bearer ${seeded.customer.token}`);
    expect(denied.status).toBe(403);

    // The first page also records late orders that other tests left behind, so ours can be later.
    const listedOrders: string[] = [];
    for (let page = 1; !listedOrders.includes(orderId); page += 1) {
      const listed = await request(seeded.app)
        .get('/api/ops/delays')
        .query({ page, page_size: 100 })
        .set('Authorization', `Bearer ${adminToken}`);
      expect(listed.status).toBe(200);
      expect(listed.body.items, 'the order is on no page').not.toHaveLength(0);
      listedOrders.push(
        ...(listed.body.items as Array<{ order_id: string }>).map((item) => item.order_id),
      );
    }
  });

  it('lets admin ask about any order and denies restaurant support access', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const token = await adminToken(env);

    const adminAsk = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(adminAsk.status).toBe(200);
    expect(adminAsk.body.facts.status).toBe('PLACED');

    const restaurant = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.restaurant.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(restaurant.status).toBe(403);
  });

  it('executes scoped tools against real order data and rejects unknown tools', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const actor = { userId: seeded.customer.id, role: 'CUSTOMER' as const };

    const snapshot = (await executeSupportTool('get_order_snapshot', {
      prisma,
      redis,
      env,
      actor,
      orderId,
    })) as { status: string };
    const timeline = (await executeSupportTool('get_order_timeline', {
      prisma,
      redis,
      env,
      actor,
      orderId,
    })) as Array<{ event_type: string }>;
    const location = (await executeSupportTool('get_latest_rider_location', {
      prisma,
      redis,
      env,
      actor,
      orderId,
    })) as { location_fresh: boolean; rider_location: unknown };
    const delay = (await executeSupportTool('classify_order_delay', {
      prisma,
      redis,
      env,
      actor,
      orderId,
    })) as { reason_code: string };

    expect(snapshot.status).toBe('PLACED');
    expect(timeline.some((event) => event.event_type === 'order.created')).toBe(true);
    expect(location.location_fresh).toBe(false);
    expect(location.rider_location).toBeNull();
    expect(delay.reason_code).toBeDefined();

    await expect(
      executeSupportTool('drop_table_orders', {
        prisma,
        redis,
        env,
        actor,
        orderId,
      }),
    ).rejects.toMatchObject({ statusCode: 422 });
  });

  it('does not present a stale rider location as live', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const webhookBody = JSON.stringify({
      id: `evt_${orderId}`,
      type: 'payment.succeeded',
      data: {
        order_id: orderId,
        amount: (
          await prisma.order.findUniqueOrThrow({
            where: { id: orderId },
            select: { totalPaise: true },
          })
        ).totalPaise,
      },
    });
    await request(seeded.app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    await prisma.order.update({
      where: { id: orderId },
      data: { assignedRiderId: seeded.rider.id, status: 'READY', paymentStatus: 'SUCCEEDED' },
    });
    const ping = await request(seeded.app)
      .post(`/api/riders/${seeded.rider.id}/location`)
      .set('Authorization', `Bearer ${seeded.rider.token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });
    expect(ping.status).toBe(200);
    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 61_000, seeded.rider.id);

    const response = await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.location_fresh).toBe(false);
    expect(response.body.facts.eta_minutes).toBeNull();
    expect(response.body.answer.toLowerCase()).toContain('stale');
    expect(response.body.delay.reason_code).toBe('RIDER_OFFLINE');
  });

  it('returns SUPPORT_BUSY when the concurrency limit is reached', async () => {
    const env = testEnv({
      AI_ENABLED: 'true',
      AI_PROVIDER: 'mock',
      AI_MAX_CONCURRENCY: '1',
      AI_TIMEOUT_MS: '2000',
    });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({ delayMs: 400 }),
    });

    const first = request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' })
      .then((response) => response);
    await new Promise((resolve) => {
      setTimeout(resolve, 80);
    });
    const second = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    const firstResult = await first;
    expect([firstResult.status, second.status].sort()).toEqual([200, 429]);
    const busy = firstResult.status === 429 ? firstResult : second;
    expect(busy.body.error.code).toBe('SUPPORT_BUSY');
  });

  it('shows operations a late order that nobody asked about, once', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const late = await createOrder(seeded.app, seeded);
    const onTime = await createOrder(seeded.app, seeded);
    await prisma.order.update({
      where: { id: late },
      data: {
        status: 'ACCEPTED',
        paymentStatus: 'SUCCEEDED',
        createdAt: new Date(Date.now() - 70 * 60_000),
        acceptedAt: new Date(Date.now() - 60 * 60_000),
      },
    });
    const token = await adminToken(env);
    for (let read = 0; read < 2; read += 1) {
      const response = await request(seeded.app)
        .get('/api/ops/delays')
        .query({ page_size: 100 })
        .set('Authorization', `Bearer ${token}`);
      expect(response.status).toBe(200);
      const items = response.body.items as Array<{ order_id: string; reason_code: string }>;
      expect(items.filter((item) => item.order_id === late)).toMatchObject([
        { reason_code: 'RESTAURANT_PREPARATION' },
      ]);
      expect(items.some((item) => item.order_id === onTime)).toBe(false);
    }
  });

  it('filters and paginates admin delay assessments', async () => {
    const env = testEnv();
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    await request(seeded.app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Why is it late?' });
    const token = await adminToken(env);

    const filtered = await request(seeded.app)
      .get('/api/ops/delays')
      .query({ reason_code: 'NOT_DELAYED', page: 1, page_size: 1 })
      .set('Authorization', `Bearer ${token}`);
    expect(filtered.status).toBe(200);
    expect(filtered.body.page).toBe(1);
    expect(filtered.body.page_size).toBe(1);
    expect(filtered.body.items.length).toBeLessThanOrEqual(1);
    if (filtered.body.items[0]) {
      expect(filtered.body.items[0].reason_code).toBe('NOT_DELAYED');
    }

    const empty = await request(seeded.app)
      .get('/api/ops/delays')
      .query({
        reason_code: 'PAYMENT_PENDING',
        from: '2099-01-01T00:00:00.000Z',
        to: '2099-01-02T00:00:00.000Z',
      })
      .set('Authorization', `Bearer ${token}`);
    expect(empty.status).toBe(200);
    expect(empty.body.items).toEqual([]);
  });

  it('rejects a mock answer that invents a live location when telemetry is stale', async () => {
    const env = testEnv({ AI_ENABLED: 'true', AI_PROVIDER: 'mock' });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({
        answer: 'The rider is live at lat 1.23 lng 4.56 and arriving now.',
      }),
    });
    const response = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.rider_location).toBeNull();
    expect(response.body.answer).not.toContain('1.23');
    expect(response.body.answer).not.toContain('4.56');
    expect(response.body.answer).toContain('PLACED');
  });

  it('rejects a mock answer that invents an ETA when facts have none', async () => {
    const env = testEnv({ AI_ENABLED: 'true', AI_PROVIDER: 'mock' });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({
        answer: 'Your order is PLACED and will arrive in 18 minutes.',
      }),
    });
    const response = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.eta_minutes).toBeNull();
    expect(response.body.answer).not.toContain('18 minutes');
    expect(response.body.answer).toContain('PLACED');
  });

  it('rejects a mock answer that invents coordinates when telemetry is fresh', async () => {
    const env = testEnv({ AI_ENABLED: 'true', AI_PROVIDER: 'mock' });
    const seeded = await seed(env);
    const orderId = await createOrder(seeded.app, seeded);
    const webhookBody = JSON.stringify({
      id: `evt_${orderId}`,
      type: 'payment.succeeded',
      data: {
        order_id: orderId,
        amount: (
          await prisma.order.findUniqueOrThrow({
            where: { id: orderId },
            select: { totalPaise: true },
          })
        ).totalPaise,
      },
    });
    await request(seeded.app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    await prisma.order.update({
      where: { id: orderId },
      data: { assignedRiderId: seeded.rider.id, status: 'READY', paymentStatus: 'SUCCEEDED' },
    });
    const ping = await request(seeded.app)
      .post(`/api/riders/${seeded.rider.id}/location`)
      .set('Authorization', `Bearer ${seeded.rider.token}`)
      .send({ lat: 19.2, lng: 73.1, sequence: 1 });
    expect(ping.status).toBe(200);

    const app = createApp({
      env,
      prisma,
      redis,
      supportProvider: createMockSupportProvider({
        answer: 'Your order is READY. The rider is at 1.23, 4.56.',
      }),
    });
    const response = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${seeded.customer.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(response.status).toBe(200);
    expect(response.body.facts.rider_location).toMatchObject({ lat: 19.2, lng: 73.1 });
    expect(response.body.answer).not.toContain('1.23');
    expect(response.body.answer).not.toContain('4.56');
    expect(response.body.answer).toContain('READY');
  });
});
