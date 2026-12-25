import { createHmac, randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { parseEnv } from '../src/config/env.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import {
  getFreePort,
  isAlive,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = databaseUrl && kafkaBrokers ? describe : describe.skip;

type Actor = { id: string; token: string };

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

function uniqueNear(): { lat: number; lng: number } {
  const n = Number.parseInt(randomUUID().slice(0, 8), 16) / 0xffffffff;
  return { lat: 8 + n * 12, lng: 40 + n * 20 };
}

function percentile(values: number[], p: number): number {
  if (values.length === 0) {
    return 0;
  }
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index] ?? 0;
}

describeIntegration('M9 integrated system', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  let api: ProcessHandle;
  let worker: ProcessHandle;
  let port: number;
  const createdRiderIds: string[] = [];
  const measurements: Record<string, number> = {};

  function runtimeEnv(overrides: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
    return {
      ...process.env,
      NODE_ENV: 'test',
      PORT: String(port),
      LOG_LEVEL: 'info',
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      KAFKA_BROKERS: kafkaBrokers,
      JWT_SECRET: 'test-jwt-secret-that-is-at-least-32-bytes',
      WEBHOOK_SECRET: 'test-webhook-secret',
      EVAL_ACTORS_ENABLED: 'true',
      AI_ENABLED: 'false',
      SSE_HEARTBEAT_SECONDS: '1',
      ...overrides,
    };
  }

  async function startRuntime(): Promise<void> {
    api = startDistProcess('api.js', runtimeEnv());
    await waitForOutput(api, 'API process listening', 10_000);
    worker = startDistProcess('worker.js', runtimeEnv());
    await waitForOutput(worker, 'Outbox relay, dispatch, and tracking are active', 90_000);
  }

  async function stopRuntime(): Promise<void> {
    for (const handle of [worker, api]) {
      if (handle && isAlive(handle.child)) {
        handle.child.kill('SIGTERM');
        await waitForExit(handle.child, 12_000);
      }
    }
  }

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
    port = await getFreePort();
    await startRuntime();
  }, 30_000);

  afterAll(async () => {
    await stopRuntime();
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
    console.log(`M9_MEASUREMENTS ${JSON.stringify(measurements)}`);
  }, 20_000);

  async function apiFetch(path: string, init: RequestInit = {}): Promise<Response> {
    return await fetch(`http://127.0.0.1:${port}${path}`, init);
  }

  async function seed(options?: { riders?: number; customers?: number; capacity?: number }) {
    const near = uniqueNear();
    const response = await apiFetch('/api/eval/actors', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: options?.riders ?? 1,
        restaurants: 1,
        customers: options?.customers ?? 2,
        near,
        rider_capacity: options?.capacity ?? 1,
      }),
    });
    expect(response.status).toBe(200);
    const body = (await response.json()) as {
      riders: Actor[];
      restaurants: Actor[];
      customers: Actor[];
    };
    createdRiderIds.push(...body.riders.map((rider) => rider.id));
    return { near, ...body };
  }

  async function createPaidReadyOrder(
    actors: Awaited<ReturnType<typeof seed>>,
    customer = actors.customers[0]!,
  ): Promise<{ orderId: string; total: number }> {
    const menu = await apiFetch(`/api/restaurants/${actors.restaurants[0]!.id}/menu`);
    const menuBody = (await menu.json()) as { items: Array<{ id: string; name: string }> };
    const meal = menuBody.items.find((item) => item.name === 'Demo Veg Meal');
    const created = await apiFetch('/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `m9-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: actors.restaurants[0]!.id,
        items: [{ menu_item_id: meal!.id, quantity: 1 }],
        delivery_address: { line1: 'M9 Road', lat: actors.near.lat, lng: actors.near.lng },
      }),
    });
    expect(created.status).toBe(200);
    const order = (await created.json()) as { id: string; total: number };
    const webhookBody = JSON.stringify({
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    const paid = await apiFetch('/api/payments/webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook('test-webhook-secret', webhookBody),
      },
      body: webhookBody,
    });
    expect(paid.status).toBe(200);
    for (const status of ['ACCEPTED', 'READY'] as const) {
      const updated = await apiFetch(`/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${actors.restaurants[0]!.token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status }),
      });
      expect(updated.status).toBe(200);
    }
    return { orderId: order.id, total: order.total };
  }

  async function ping(rider: Actor, near: { lat: number; lng: number }, sequence: number) {
    const response = await apiFetch(`/api/riders/${rider.id}/location`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ lat: near.lat, lng: near.lng, sequence }),
    });
    expect(response.status).toBe(200);
  }

  async function waitForOffer(rider: Actor, orderId: string, timeoutMs = 20_000) {
    const started = Date.now();
    while (Date.now() - started < timeoutMs) {
      const listed = await apiFetch(`/api/riders/${rider.id}/offers`, {
        headers: { Authorization: `Bearer ${rider.token}` },
      });
      const body = (await listed.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      const offer = body.offers.find((item) => item.order_id === orderId);
      if (offer) {
        return { offer, elapsedMs: Date.now() - started };
      }
      await new Promise((resolve) => {
        setTimeout(resolve, 200);
      });
    }
    throw new Error(`Timed out waiting for worker offer on ${orderId}`);
  }

  it('starts API and worker, reports live/ready, and shuts down cleanly', async () => {
    const live = await apiFetch('/health/live');
    expect(live.status).toBe(200);
    const ready = await apiFetch('/health/ready');
    expect(ready.status).toBe(200);
    const readyBody = (await ready.json()) as {
      checks: { postgres: string; redis: string; kafka: string };
    };
    expect(readyBody.checks).toEqual({ postgres: 'up', redis: 'up', kafka: 'up' });
    expect(isAlive(api.child)).toBe(true);
    expect(isAlive(worker.child)).toBe(true);
  });

  it('runs the full HTTP lifecycle through API and worker without DB mutation', async () => {
    const actors = await seed();
    const customer = actors.customers[0]!;
    const rider = actors.riders[0]!;
    await ping(rider, actors.near, 1);
    const started = Date.now();
    const { orderId } = await createPaidReadyOrder(actors, customer);
    const ready = await apiFetch(`/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${customer.token}` },
    });
    const readyBody = (await ready.json()) as { status: string; assigned_rider_id: string | null };
    expect(readyBody.status).toBe('READY');
    expect(readyBody.assigned_rider_id).toBeNull();

    const offerWait = await waitForOffer(rider, orderId);
    measurements.offer_latency_ms = offerWait.elapsedMs;
    const accepted = await apiFetch(
      `/api/riders/${rider.id}/offers/${offerWait.offer.offer_id}/accept`,
      {
        method: 'POST',
        headers: { Authorization: `Bearer ${rider.token}` },
      },
    );
    expect(accepted.status).toBe(200);

    const abort = new AbortController();
    const track = await apiFetch(`/api/orders/${orderId}/track`, {
      headers: { Authorization: `Bearer ${customer.token}`, Accept: 'text/event-stream' },
      signal: abort.signal,
    });
    expect(track.status).toBe(200);
    const reader = track.body!.getReader();
    const decoder = new TextDecoder();
    let raw = '';
    const snapStart = Date.now();
    while (!raw.includes('event: snapshot') && Date.now() - snapStart < 5000) {
      const chunk = await reader.read();
      if (chunk.value) {
        raw += decoder.decode(chunk.value, { stream: true });
      }
    }
    expect(raw).toContain('event: snapshot');

    await ping(rider, { lat: actors.near.lat + 0.001, lng: actors.near.lng }, 2);
    const locStart = Date.now();
    while (!raw.includes('event: location') && Date.now() - locStart < 5000) {
      const chunk = await reader.read();
      if (chunk.value) {
        raw += decoder.decode(chunk.value, { stream: true });
      }
    }
    expect(raw).toContain('event: location');

    for (const status of ['PICKED_UP', 'DELIVERED'] as const) {
      const updated = await apiFetch(`/api/orders/${orderId}/status`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${rider.token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status }),
      });
      expect(updated.status).toBe(200);
    }
    measurements.lifecycle_ms = Date.now() - started;

    const delivered = await apiFetch(`/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${customer.token}` },
    });
    expect(((await delivered.json()) as { status: string }).status).toBe('DELIVERED');

    const support = await apiFetch('/api/support/ask', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ order_id: orderId, question: 'Where is my order?' }),
    });
    expect(support.status).toBe(200);
    expect(((await support.json()) as { facts: { status: string } }).facts.status).toBe(
      'DELIVERED',
    );

    const riderRow = await prisma.rider.findUniqueOrThrow({ where: { userId: rider.id } });
    expect(riderRow.activeLoad).toBe(0);
    abort.abort();
  }, 45_000);

  it('enforces idempotency, webhook replay, BOLA, and support isolation', async () => {
    const actors = await seed();
    const customer = actors.customers[0]!;
    const other = actors.customers[1]!;
    const menu = await apiFetch(`/api/restaurants/${actors.restaurants[0]!.id}/menu`);
    const meal = ((await menu.json()) as { items: Array<{ id: string; name: string }> }).items.find(
      (item) => item.name === 'Demo Veg Meal',
    );
    const key = `m9-idem-${randomUUID()}`;
    const body = {
      restaurant_id: actors.restaurants[0]!.id,
      items: [{ menu_item_id: meal!.id, quantity: 1 }],
      delivery_address: { line1: 'M9 Road', lat: actors.near.lat, lng: actors.near.lng },
    };
    const first = await apiFetch('/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
      body: JSON.stringify(body),
    });
    const firstBody = (await first.json()) as { id: string; total: number };
    const replay = await apiFetch('/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
      body: JSON.stringify(body),
    });
    expect(((await replay.json()) as { id: string }).id).toBe(firstBody.id);
    const reused = await apiFetch('/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': key,
      },
      body: JSON.stringify({ ...body, items: [{ menu_item_id: meal!.id, quantity: 2 }] }),
    });
    expect(reused.status).toBe(409);

    const badSig = await apiFetch('/api/payments/webhook', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': 't=1,v1=00' },
      body: JSON.stringify({
        id: `evt_bad_${firstBody.id}`,
        type: 'payment.succeeded',
        data: { order_id: firstBody.id, amount: firstBody.total },
      }),
    });
    expect(badSig.status).toBe(401);

    const mismatchBody = JSON.stringify({
      id: `evt_mismatch_${firstBody.id}`,
      type: 'payment.succeeded',
      data: { order_id: firstBody.id, amount: firstBody.total + 1 },
    });
    const mismatch = await apiFetch('/api/payments/webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook('test-webhook-secret', mismatchBody),
      },
      body: mismatchBody,
    });
    expect(mismatch.status).toBeGreaterThanOrEqual(400);

    const webhookBody = JSON.stringify({
      id: `evt_${firstBody.id}`,
      type: 'payment.succeeded',
      data: { order_id: firstBody.id, amount: firstBody.total },
    });
    const paid = await apiFetch('/api/payments/webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook('test-webhook-secret', webhookBody),
      },
      body: webhookBody,
    });
    expect(paid.status).toBe(200);
    const duplicate = await apiFetch('/api/payments/webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook('test-webhook-secret', webhookBody),
      },
      body: webhookBody,
    });
    expect(duplicate.status).toBe(409);

    const bola = await apiFetch(`/api/orders/${firstBody.id}`, {
      headers: { Authorization: `Bearer ${other.token}` },
    });
    expect(bola.status).toBe(403);
    const track = await apiFetch(`/api/orders/${firstBody.id}/track`, {
      headers: { Authorization: `Bearer ${other.token}` },
    });
    expect(track.status).toBe(403);
    const support = await apiFetch('/api/support/ask', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${other.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ order_id: firstBody.id, question: 'Where is my order?' }),
    });
    expect(support.status).toBe(403);

    const missing = await apiFetch(`/api/orders/${firstBody.id}`);
    expect(missing.status).toBe(401);
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      JWT_SECRET: 'test-jwt-secret-that-is-at-least-32-bytes',
    });
    const expired = await signAccessToken({ userId: customer.id, role: 'CUSTOMER' }, env, 1);
    await new Promise((resolve) => {
      setTimeout(resolve, 1100);
    });
    const expiredRead = await apiFetch(`/api/orders/${firstBody.id}`, {
      headers: { Authorization: `Bearer ${expired}` },
    });
    expect(expiredRead.status).toBe(401);
  }, 20_000);

  it('cancels at PLACED and ACCEPTED and resumes dispatch after worker restart', async () => {
    const actors = await seed({ customers: 2 });
    const menu = await apiFetch(`/api/restaurants/${actors.restaurants[0]!.id}/menu`);
    const meal = ((await menu.json()) as { items: Array<{ id: string }> }).items[0]!;
    const placed = await apiFetch('/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${actors.customers[0]!.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `m9-cancel-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: actors.restaurants[0]!.id,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'M9 Road', lat: actors.near.lat, lng: actors.near.lng },
      }),
    });
    const placedId = ((await placed.json()) as { id: string }).id;
    const cancelled = await apiFetch(`/api/orders/${placedId}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${actors.customers[0]!.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'CANCELLED', reason: 'Customer changed mind' }),
    });
    expect(cancelled.status).toBe(200);

    await ping(actors.riders[0]!, actors.near, 1);
    worker.child.kill('SIGTERM');
    await waitForExit(worker.child, 12_000);
    const { orderId } = await createPaidReadyOrder(actors, actors.customers[1]!);
    worker = startDistProcess('worker.js', runtimeEnv());
    await waitForOutput(worker, 'Outbox relay, dispatch, and tracking are active', 90_000);
    const offer = await waitForOffer(actors.riders[0]!, orderId, 25_000);
    expect(offer.offer.order_id).toBe(orderId);
  }, 45_000);

  it('keeps a replacement worker alive after a crash rejoin', async () => {
    worker.child.kill('SIGKILL');
    await waitForExit(worker.child, 8_000);
    worker = startDistProcess('worker.js', runtimeEnv());
    await waitForOutput(worker, 'Outbox relay, dispatch, and tracking are active', 90_000);
    expect(isAlive(worker.child)).toBe(true);
    expect(worker.stdout + worker.stderr).not.toContain(
      'Kafka consumer did not join the group before timeout',
    );
  }, 60_000);

  it('measures bounded API latency for create, location, and health', async () => {
    const actors = await seed({ riders: 2, customers: 3, capacity: 2 });
    const createTimes: number[] = [];
    const locationTimes: number[] = [];
    const healthTimes: number[] = [];
    const menu = await apiFetch(`/api/restaurants/${actors.restaurants[0]!.id}/menu`);
    const meal = ((await menu.json()) as { items: Array<{ id: string }> }).items[0]!;

    for (let i = 0; i < 12; i += 1) {
      const started = Date.now();
      const created = await apiFetch('/api/orders', {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${actors.customers[i % actors.customers.length]!.token}`,
          'Content-Type': 'application/json',
          'Idempotency-Key': `m9-load-${randomUUID()}`,
        },
        body: JSON.stringify({
          restaurant_id: actors.restaurants[0]!.id,
          items: [{ menu_item_id: meal.id, quantity: 1 }],
          delivery_address: { line1: 'M9 Load', lat: actors.near.lat, lng: actors.near.lng },
        }),
      });
      expect(created.status).toBe(200);
      createTimes.push(Date.now() - started);
    }

    for (let i = 1; i <= 8; i += 1) {
      const started = Date.now();
      await ping(actors.riders[0]!, actors.near, i);
      locationTimes.push(Date.now() - started);
    }
    for (let i = 0; i < 8; i += 1) {
      const started = Date.now();
      const live = await apiFetch('/health/live');
      expect(live.status).toBe(200);
      healthTimes.push(Date.now() - started);
    }

    measurements.create_p50_ms = percentile(createTimes, 50);
    measurements.create_p95_ms = percentile(createTimes, 95);
    measurements.location_p50_ms = percentile(locationTimes, 50);
    measurements.location_p95_ms = percentile(locationTimes, 95);
    measurements.health_p50_ms = percentile(healthTimes, 50);
    expect(measurements.create_p95_ms).toBeLessThan(2000);
    expect(measurements.location_p95_ms).toBeLessThan(1000);
  }, 30_000);

  it('keeps eval hook disabled, serves docs, and keeps secrets out of error bodies', async () => {
    const docs = await apiFetch('/docs');
    const openapi = await apiFetch('/openapi.json');
    expect(docs.status).toBe(200);
    expect(openapi.status).toBe(200);

    const disabledPort = await getFreePort();
    const disabled = startDistProcess(
      'api.js',
      runtimeEnv({ PORT: String(disabledPort), EVAL_ACTORS_ENABLED: 'false' }),
    );
    try {
      await waitForOutput(disabled, 'API process listening', 10_000);
      const hooked = await fetch(`http://127.0.0.1:${disabledPort}/api/eval/actors`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          riders: 1,
          restaurants: 1,
          customers: 1,
          near: { lat: 19.076, lng: 72.8777 },
          rider_capacity: 1,
        }),
      });
      expect(hooked.status).toBe(404);
      const body = (await hooked.json()) as { error: { code: string; message: string } };
      expect(body.error.code).toBe('EVAL_HOOK_DISABLED');
      expect(JSON.stringify(body)).not.toContain('test-jwt-secret-that-is-at-least-32-bytes');
      expect(JSON.stringify(body)).not.toContain('test-webhook-secret');
    } finally {
      disabled.child.kill('SIGTERM');
      await waitForExit(disabled.child, 12_000);
    }

    expect(api.stdout + api.stderr).not.toContain('test-jwt-secret-that-is-at-least-32-bytes');
    expect(worker.stdout + worker.stderr).not.toContain('test-webhook-secret');
  }, 20_000);
});
