import { createHmac, randomUUID } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { Kafka } from 'kafkajs';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv, type Env } from '../src/config/env.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { createTrackingHub, type TrackingHub } from '../src/modules/tracking/hub.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { subscribeWorkerWake } from '../src/infrastructure/outbox/wake.js';
import { startOutboxRelay, type OutboxRelayHandle } from '../src/workers/outbox-relay.worker.js';
import { startTrackingRelay } from '../src/workers/tracking-relay.worker.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = databaseUrl && kafkaBrokers ? describe : describe.skip;

type Actor = { id: string; token: string };
type SseEvent = { event: string; data: string; id?: string };

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

function uniqueNear(): { lat: number; lng: number } {
  const n = Number.parseInt(randomUUID().slice(0, 8), 16) / 0xffffffff;
  return { lat: 8 + n * 12, lng: 40 + n * 20 };
}

async function readSseEvents(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  options: { until: (events: SseEvent[], raw: string) => boolean; timeoutMs: number },
): Promise<{ events: SseEvent[]; raw: string }> {
  const decoder = new TextDecoder();
  const events: SseEvent[] = [];
  let raw = '';
  let buffer = '';
  const started = Date.now();

  while (Date.now() - started < options.timeoutMs) {
    const remaining = options.timeoutMs - (Date.now() - started);
    const chunk = await Promise.race([
      reader.read(),
      new Promise<{ done: true; value: undefined }>((resolve) => {
        setTimeout(() => resolve({ done: true, value: undefined }), remaining);
      }),
    ]);
    if (chunk.done && chunk.value === undefined && Date.now() - started >= options.timeoutMs) {
      break;
    }
    if (chunk.value) {
      const text = decoder.decode(chunk.value, { stream: true });
      raw += text;
      buffer += text;
      const parts = buffer.split('\n\n');
      buffer = parts.pop() ?? '';
      for (const part of parts) {
        const lines = part.split('\n');
        const eventLine = lines.find((line) => line.startsWith('event: '));
        const dataLine = lines.find((line) => line.startsWith('data: '));
        const idLine = lines.find((line) => line.startsWith('id: '));
        if (eventLine && dataLine) {
          events.push({
            event: eventLine.slice(7),
            data: dataLine.slice(6),
            id: idLine?.slice(4),
          });
        }
      }
    }
    if (options.until(events, raw)) {
      return { events, raw };
    }
    if (chunk.done && chunk.value === undefined) {
      break;
    }
  }

  throw new Error(`Timed out waiting for SSE events. raw=${raw}`);
}

describeIntegration('M7 live order tracking', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  let kafka: Kafka;
  let hub: TrackingHub;
  let server: Server;
  let port: number;
  let env: Env;
  let relay: OutboxRelayHandle;
  let wake: { stop: () => Promise<void> };
  let trackingStop: () => Promise<void>;
  const createdRiderIds: string[] = [];

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
    await prisma.outboxEvent.updateMany({
      where: { publishedAt: null, deadLetteredAt: null },
      data: { availableAt: new Date('2099-01-01T00:00:00.000Z') },
    });
    kafka = new Kafka({
      clientId: `tomato-m7-test-${randomUUID()}`,
      brokers: (kafkaBrokers ?? '').split(','),
    });
    env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      KAFKA_BROKERS: kafkaBrokers,
      EVAL_ACTORS_ENABLED: 'true',
      SSE_HEARTBEAT_SECONDS: '1',
    });
    hub = createTrackingHub({ prisma, redis, env });
    const app = createApp({ env, prisma, redis, trackingHub: hub });
    server = createServer(app);
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => resolve());
    });
    const address = server.address();
    if (!address || typeof address === 'string') {
      throw new Error('Tracking test server did not bind a TCP port');
    }
    port = address.port;

    const tracking = await startTrackingRelay({ prisma, redis, kafka });
    trackingStop = tracking.stop;
    relay = startOutboxRelay({
      prisma,
      kafka,
      env,
      workerId: `m7-test-${process.pid}`,
    });
    // As in src/worker.ts: the relay sleeps until the API reports new work.
    wake = subscribeWorkerWake(redis, () => relay.wake());
  }, 30_000);

  afterAll(async () => {
    await wake.stop();
    await relay.stop();
    await trackingStop();
    await hub.close();
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => {
      server.close((error) => {
        if (error) {
          reject(error);
          return;
        }
        resolve();
      });
    });
    await disconnectKafkaProducer();
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
  }, 20_000);

  async function seed(options?: { customers?: number }): Promise<{
    app: ReturnType<typeof createApp>;
    near: { lat: number; lng: number };
    rider: Actor;
    restaurant: Actor;
    customer: Actor;
    otherCustomer?: Actor;
  }> {
    const near = uniqueNear();
    const app = createApp({ env, prisma, redis, trackingHub: hub });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: options?.customers ?? 1,
        near,
        rider_capacity: 1,
      });
    expect(actors.status).toBe(200);
    const rider = (actors.body.riders as Actor[])[0]!;
    createdRiderIds.push(rider.id);
    const customers = actors.body.customers as Actor[];
    return {
      app,
      near,
      rider,
      restaurant: (actors.body.restaurants as Actor[])[0]!,
      customer: customers[0]!,
      otherCustomer: customers[1],
    };
  }

  async function ping(rider: Actor, near: { lat: number; lng: number }, sequence: number) {
    const response = await fetch(`http://127.0.0.1:${port}/api/riders/${rider.id}/location`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ lat: near.lat, lng: near.lng, sequence }),
    });
    expect(response.status).toBe(200);
  }

  async function assignedOrder(seeded: Awaited<ReturnType<typeof seed>>): Promise<string> {
    const menu = await fetch(
      `http://127.0.0.1:${port}/api/restaurants/${seeded.restaurant.id}/menu`,
    );
    const menuBody = (await menu.json()) as { items: Array<{ id: string; name: string }> };
    const meal = menuBody.items.find((item) => item.name === 'Demo Veg Meal');
    expect(meal).toBeDefined();
    const created = await fetch(`http://127.0.0.1:${port}/api/orders`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${seeded.customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `m7-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: seeded.restaurant.id,
        items: [{ menu_item_id: meal!.id, quantity: 1 }],
        delivery_address: { line1: 'M7 Road', lat: seeded.near.lat, lng: seeded.near.lng },
      }),
    });
    expect(created.status).toBe(200);
    const order = (await created.json()) as { id: string; total: number };
    const webhookBody = JSON.stringify({
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    const paid = await fetch(`http://127.0.0.1:${port}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(env.WEBHOOK_SECRET, webhookBody),
      },
      body: webhookBody,
    });
    expect(paid.status).toBe(200);
    for (const status of ['ACCEPTED', 'READY'] as const) {
      const updated = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${seeded.restaurant.token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status }),
      });
      expect(updated.status).toBe(200);
    }
    await ping(seeded.rider, seeded.near, 1);
    await handleDispatchRequested({ prisma, redis, env, orderId: order.id });
    const offer = await prisma.offer.findFirstOrThrow({
      where: { orderId: order.id, status: 'PENDING' },
    });
    const accepted = await fetch(
      `http://127.0.0.1:${port}/api/riders/${seeded.rider.id}/offers/${offer.id}/accept`,
      {
        method: 'POST',
        headers: { Authorization: `Bearer ${seeded.rider.token}` },
      },
    );
    expect(accepted.status).toBe(200);
    return order.id;
  }

  async function openTrack(orderId: string, token: string) {
    const abort = new AbortController();
    const response = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}/track`, {
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: 'text/event-stream',
      },
      signal: abort.signal,
    });
    return { response, abort };
  }

  it('rejects cross-customer tracking before opening a stream', async () => {
    const seeded = await seed({ customers: 2 });
    const orderId = await assignedOrder(seeded);
    const denied = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}/track`, {
      headers: { Authorization: `Bearer ${seeded.otherCustomer!.token}` },
    });
    expect(denied.status).toBe(403);
    expect(denied.headers.get('content-type')).toContain('application/json');
    const body = (await denied.json()) as { error: { code: string } };
    expect(body.error.code).toBe('FORBIDDEN');
  });

  it('rejects unauthenticated tracking before opening a stream', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    const denied = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}/track`);
    expect(denied.status).toBe(401);
    expect(denied.headers.get('content-type')).toContain('application/json');
  });

  it('returns null ETA when no rider is assigned and READY does not assign inside HTTP', async () => {
    const seeded = await seed();
    const menu = await fetch(
      `http://127.0.0.1:${port}/api/restaurants/${seeded.restaurant.id}/menu`,
    );
    const menuBody = (await menu.json()) as { items: Array<{ id: string; name: string }> };
    const meal = menuBody.items.find((item) => item.name === 'Demo Veg Meal');
    const created = await fetch(`http://127.0.0.1:${port}/api/orders`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${seeded.customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `m7-ready-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: seeded.restaurant.id,
        items: [{ menu_item_id: meal!.id, quantity: 1 }],
        delivery_address: { line1: 'M7 Road', lat: seeded.near.lat, lng: seeded.near.lng },
      }),
    });
    const order = (await created.json()) as { id: string; total: number };
    const webhookBody = JSON.stringify({
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`http://127.0.0.1:${port}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(env.WEBHOOK_SECRET, webhookBody),
      },
      body: webhookBody,
    });
    for (const status of ['ACCEPTED', 'READY'] as const) {
      await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${seeded.restaurant.token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status }),
      });
    }
    await ping(seeded.rider, seeded.near, 1);
    const readyRead = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}`, {
      headers: { Authorization: `Bearer ${seeded.customer.token}` },
    });
    const readyBody = (await readyRead.json()) as {
      status: string;
      assigned_rider_id: string | null;
      eta_minutes: number | null;
      estimated_delivery_at: string | null;
    };
    expect(readyBody.status).toBe('READY');
    expect(readyBody.assigned_rider_id).toBeNull();
    expect(readyBody.eta_minutes).toBeNull();
    expect(readyBody.estimated_delivery_at).toBeNull();
  });

  it('rejects a JWT supplied only in the query string', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    const denied = await fetch(
      `http://127.0.0.1:${port}/api/orders/${orderId}/track?access_token=${seeded.customer.token}`,
    );
    expect(denied.status).toBe(401);
  });

  it('sends a snapshot, live location, heartbeat, and computed ETA', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);

    const orderRead = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${seeded.customer.token}` },
    });
    expect(orderRead.status).toBe(200);
    const orderBody = (await orderRead.json()) as {
      eta_minutes: number | null;
      estimated_delivery_at: string | null;
    };
    expect(orderBody.eta_minutes).not.toBeNull();
    expect(orderBody.estimated_delivery_at).toMatch(/^\d{4}-\d{2}-\d{2}T/);

    const { response, abort } = await openTrack(orderId, seeded.customer.token);
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toContain('text/event-stream');
    expect(response.headers.get('cache-control')).toContain('no-cache');
    expect(response.headers.get('x-accel-buffering')).toBe('no');
    expect(response.body).toBeTruthy();
    const reader = response.body!.getReader();

    const snapshotRead = await readSseEvents(reader, {
      timeoutMs: 5000,
      until: (events) => events.some((event) => event.event === 'snapshot'),
    });
    const snapshot = JSON.parse(
      snapshotRead.events.find((event) => event.event === 'snapshot')!.data,
    ) as {
      order_id: string;
      status: string;
      assigned_rider_id: string;
      eta_minutes: number | null;
      location_fresh: boolean;
    };
    expect(snapshot.order_id).toBe(orderId);
    expect(snapshot.status).toBe('READY');
    expect(snapshot.assigned_rider_id).toBe(seeded.rider.id);
    expect(snapshot.location_fresh).toBe(true);
    expect(snapshot.eta_minutes).not.toBeNull();

    await ping(seeded.rider, { lat: seeded.near.lat + 0.01, lng: seeded.near.lng + 0.01 }, 2);
    const live = await readSseEvents(reader, {
      timeoutMs: 5000,
      until: (events, raw) =>
        events.some((event) => event.event === 'location') && raw.includes(': heartbeat'),
    });
    const location = JSON.parse(live.events.find((event) => event.event === 'location')!.data) as {
      order_id: string;
      lat: number;
      sequence: number;
    };
    expect(location.order_id).toBe(orderId);
    expect(location.sequence).toBe(2);
    expect(live.raw).toContain(': heartbeat');

    abort.abort();
    await new Promise((resolve) => {
      setTimeout(resolve, 100);
    });
    expect(hub.subscriberCount(orderId)).toBe(0);
  }, 20_000);

  it('returns a fresh snapshot on reconnect and null ETA without a fresh location', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    await ping(seeded.rider, { lat: seeded.near.lat + 0.02, lng: seeded.near.lng }, 2);

    const first = await openTrack(orderId, seeded.customer.token);
    const firstReader = first.response.body!.getReader();
    await readSseEvents(firstReader, {
      timeoutMs: 5000,
      until: (events) => events.some((event) => event.event === 'snapshot'),
    });
    first.abort.abort();

    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 61_000, seeded.rider.id);
    const staleRead = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${seeded.customer.token}` },
    });
    const staleBody = (await staleRead.json()) as { eta_minutes: number | null };
    expect(staleBody.eta_minutes).toBeNull();

    const second = await openTrack(orderId, seeded.customer.token);
    const secondReader = second.response.body!.getReader();
    const reconnect = await readSseEvents(secondReader, {
      timeoutMs: 5000,
      until: (events) => events.some((event) => event.event === 'snapshot'),
    });
    const snapshot = JSON.parse(
      reconnect.events.find((event) => event.event === 'snapshot')!.data,
    ) as {
      location_fresh: boolean;
      eta_minutes: number | null;
      rider_location: { lat: number } | null;
    };
    expect(snapshot.location_fresh).toBe(false);
    expect(snapshot.eta_minutes).toBeNull();
    expect(snapshot.rider_location?.lat).toBeCloseTo(seeded.near.lat + 0.02);
    second.abort.abort();
  }, 20_000);

  it('emits a null ETA on an open stream after the rider location becomes stale', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    const pickedUp = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${seeded.rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'PICKED_UP' }),
    });
    expect(pickedUp.status).toBe(200);

    // Three seconds later this rider has been silent for the whole offline window.
    await redis.zadd(RIDER_LAST_SEEN_KEY, Date.now() - 57_000, seeded.rider.id);
    const { response, abort } = await openTrack(orderId, seeded.customer.token);
    const reader = response.body!.getReader();
    const snapshotRead = await readSseEvents(reader, {
      timeoutMs: 5000,
      until: (events) => events.some((event) => event.event === 'snapshot'),
    });
    const snapshot = JSON.parse(
      snapshotRead.events.find((event) => event.event === 'snapshot')!.data,
    ) as { eta_minutes: number | null };
    expect(snapshot.eta_minutes).not.toBeNull();

    const live = await readSseEvents(reader, {
      timeoutMs: 8000,
      until: (events) =>
        events.some((event) => {
          if (event.event !== 'eta') {
            return false;
          }
          const payload = JSON.parse(event.data) as { eta_minutes?: number | null };
          return payload.eta_minutes === null;
        }),
    });
    expect(
      live.events.some((event) => {
        if (event.event !== 'eta') {
          return false;
        }
        const payload = JSON.parse(event.data) as { eta_minutes?: number | null };
        return payload.eta_minutes === null;
      }),
    ).toBe(true);
    const staleGet = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${seeded.customer.token}` },
    });
    const staleBody = (await staleGet.json()) as { eta_minutes: number | null };
    expect(staleBody.eta_minutes).toBeNull();
    abort.abort();
  }, 20_000);

  it('delivers a status event after pickup through Kafka and Redis', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    const { response, abort } = await openTrack(orderId, seeded.customer.token);
    const reader = response.body!.getReader();
    await readSseEvents(reader, {
      timeoutMs: 5000,
      until: (events) => events.some((event) => event.event === 'snapshot'),
    });

    const pickedUp = await fetch(`http://127.0.0.1:${port}/api/orders/${orderId}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${seeded.rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'PICKED_UP' }),
    });
    expect(pickedUp.status).toBe(200);

    const live = await readSseEvents(reader, {
      timeoutMs: 20_000,
      until: (events) =>
        events.some((event) => {
          if (event.event !== 'status') {
            return false;
          }
          const payload = JSON.parse(event.data) as { status?: string };
          return payload.status === 'PICKED_UP';
        }),
    });
    expect(live.events.some((event) => event.event === 'status')).toBe(true);
    abort.abort();
  }, 25_000);

  it('fans a rider location out to two concurrent subscribers of the same order', async () => {
    const seeded = await seed();
    const orderId = await assignedOrder(seeded);
    const first = await openTrack(orderId, seeded.customer.token);
    const second = await openTrack(orderId, seeded.restaurant.token);
    const firstReader = first.response.body!.getReader();
    const secondReader = second.response.body!.getReader();
    await Promise.all([
      readSseEvents(firstReader, {
        timeoutMs: 5000,
        until: (events) => events.some((event) => event.event === 'snapshot'),
      }),
      readSseEvents(secondReader, {
        timeoutMs: 5000,
        until: (events) => events.some((event) => event.event === 'snapshot'),
      }),
    ]);
    expect(hub.subscriberCount(orderId)).toBe(2);

    await ping(seeded.rider, { lat: seeded.near.lat + 0.015, lng: seeded.near.lng }, 3);
    const [firstLive, secondLive] = await Promise.all([
      readSseEvents(firstReader, {
        timeoutMs: 5000,
        until: (events) => events.some((event) => event.event === 'location'),
      }),
      readSseEvents(secondReader, {
        timeoutMs: 5000,
        until: (events) => events.some((event) => event.event === 'location'),
      }),
    ]);
    expect(firstLive.events.some((event) => event.event === 'location')).toBe(true);
    expect(secondLive.events.some((event) => event.event === 'location')).toBe(true);
    first.abort.abort();
    second.abort.abort();
  }, 20_000);

  it('sends heartbeats without querying PostgreSQL', async () => {
    const queryPrisma = new PrismaClient({
      datasources: { db: { url: databaseUrl } },
      log: [{ emit: 'event', level: 'query' }],
    });
    await queryPrisma.$connect();
    let queryCount = 0;
    queryPrisma.$on('query', () => {
      queryCount += 1;
    });

    const localHub = createTrackingHub({ prisma: queryPrisma, redis, env });
    const localApp = createApp({ env, prisma: queryPrisma, redis, trackingHub: localHub });
    const localServer = createServer(localApp);
    await new Promise<void>((resolve) => {
      localServer.listen(0, '127.0.0.1', () => resolve());
    });
    const address = localServer.address();
    if (!address || typeof address === 'string') {
      throw new Error('Heartbeat test server did not bind a TCP port');
    }

    try {
      const seeded = await seed();
      const orderId = await assignedOrder(seeded);
      const abort = new AbortController();
      const response = await fetch(`http://127.0.0.1:${address.port}/api/orders/${orderId}/track`, {
        headers: {
          Authorization: `Bearer ${seeded.customer.token}`,
          Accept: 'text/event-stream',
        },
        signal: abort.signal,
      });
      expect(response.status).toBe(200);
      const reader = response.body!.getReader();
      await readSseEvents(reader, {
        timeoutMs: 5000,
        until: (events) => events.some((event) => event.event === 'snapshot'),
      });
      const afterSnapshot = queryCount;
      const heartbeats = await readSseEvents(reader, {
        timeoutMs: 3500,
        until: (_events, raw) => (raw.match(/: heartbeat/g) ?? []).length >= 2,
      });
      expect(heartbeats.raw).toContain(': heartbeat');
      expect(queryCount).toBe(afterSnapshot);
      abort.abort();
    } finally {
      await localHub.close();
      localServer.closeAllConnections();
      await new Promise<void>((resolve, reject) => {
        localServer.close((error) => {
          if (error) {
            reject(error);
            return;
          }
          resolve();
        });
      });
      await queryPrisma.$disconnect();
    }
  }, 20_000);
});
