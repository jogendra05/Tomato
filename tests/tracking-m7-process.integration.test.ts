import { createHmac, randomUUID } from 'node:crypto';
import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { getFreePort } from './helpers/process.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { parseEnv } from '../src/config/env.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = databaseUrl && kafkaBrokers ? describe : describe.skip;
const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

type Actor = { id: string; token: string };

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

function uniqueNear(): { lat: number; lng: number } {
  const n = Number.parseInt(randomUUID().slice(0, 8), 16) / 0xffffffff;
  return { lat: 8 + n * 12, lng: 40 + n * 20 };
}

async function waitForOutput(
  child: ChildProcess,
  pattern: string,
  timeoutMs: number,
  output: { stdout: string; stderr: string },
): Promise<void> {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (output.stdout.includes(pattern) || output.stderr.includes(pattern)) {
      return;
    }
    if (child.exitCode !== null) {
      throw new Error(
        `Process exited before "${pattern}". stdout=${output.stdout} stderr=${output.stderr}`,
      );
    }
    await new Promise((resolve) => {
      setTimeout(resolve, 50);
    });
  }
  throw new Error(
    `Timed out waiting for "${pattern}". stdout=${output.stdout} stderr=${output.stderr}`,
  );
}

describeIntegration('M7 API and worker tracking path', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  let api: ChildProcess | undefined;
  let worker: ChildProcess | undefined;
  let port: number;
  const createdRiderIds: string[] = [];

  beforeAll(async () => {
    const apiEntry = path.join(repoRoot, 'dist', 'api.js');
    const workerEntry = path.join(repoRoot, 'dist', 'worker.js');
    if (!existsSync(apiEntry) || !existsSync(workerEntry)) {
      throw new Error('dist/api.js or dist/worker.js is missing; run npm run build first');
    }

    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();

    port = await getFreePort();
    const sharedEnv = {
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
      SSE_HEARTBEAT_SECONDS: '1',
    };

    const apiOutput = { stdout: '', stderr: '' };
    api = spawn(process.execPath, [apiEntry], {
      cwd: repoRoot,
      env: sharedEnv,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    api.stdout?.on('data', (chunk: Buffer) => {
      apiOutput.stdout += chunk.toString('utf8');
    });
    api.stderr?.on('data', (chunk: Buffer) => {
      apiOutput.stderr += chunk.toString('utf8');
    });
    await waitForOutput(api, 'API process listening', 10_000, apiOutput);

    const workerOutput = { stdout: '', stderr: '' };
    worker = spawn(process.execPath, [workerEntry], {
      cwd: repoRoot,
      env: sharedEnv,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    worker.stdout?.on('data', (chunk: Buffer) => {
      workerOutput.stdout += chunk.toString('utf8');
    });
    worker.stderr?.on('data', (chunk: Buffer) => {
      workerOutput.stderr += chunk.toString('utf8');
    });
    await waitForOutput(
      worker,
      'Outbox relay, dispatch, and tracking are active',
      90_000,
      workerOutput,
    );
  }, 120_000);

  afterAll(async () => {
    for (const child of [api, worker]) {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
        await new Promise<void>((resolve) => {
          const timeout = setTimeout(() => {
            child.kill('SIGKILL');
            resolve();
          }, 8000);
          child.once('exit', () => {
            clearTimeout(timeout);
            resolve();
          });
        });
      }
    }
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
  }, 20_000);

  it('delivers PICKED_UP over SSE through the real API, worker, Kafka, and Redis path', async () => {
    const near = uniqueNear();
    const actorsResponse = await fetch(`http://127.0.0.1:${port}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 1,
        restaurants: 1,
        customers: 1,
        near,
        rider_capacity: 1,
      }),
    });
    expect(actorsResponse.status).toBe(200);
    const actors = (await actorsResponse.json()) as {
      riders: Actor[];
      restaurants: Actor[];
      customers: Actor[];
    };
    const rider = actors.riders[0]!;
    const restaurant = actors.restaurants[0]!;
    const customer = actors.customers[0]!;
    createdRiderIds.push(rider.id);

    const menu = await fetch(`http://127.0.0.1:${port}/api/restaurants/${restaurant.id}/menu`);
    const menuBody = (await menu.json()) as { items: Array<{ id: string; name: string }> };
    const meal = menuBody.items.find((item) => item.name === 'Demo Veg Meal');
    const created = await fetch(`http://127.0.0.1:${port}/api/orders`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `m7-proc-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: restaurant.id,
        items: [{ menu_item_id: meal!.id, quantity: 1 }],
        delivery_address: { line1: 'M7 Process Road', lat: near.lat, lng: near.lng },
      }),
    });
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
        'X-Signature': signWebhook('test-webhook-secret', webhookBody),
      },
      body: webhookBody,
    });
    expect(paid.status).toBe(200);
    for (const status of ['ACCEPTED', 'READY'] as const) {
      const updated = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${restaurant.token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ status }),
      });
      expect(updated.status).toBe(200);
    }

    const ping = await fetch(`http://127.0.0.1:${port}/api/riders/${rider.id}/location`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ lat: near.lat, lng: near.lng, sequence: 1 }),
    });
    expect(ping.status).toBe(200);

    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      KAFKA_BROKERS: kafkaBrokers,
    });
    await handleDispatchRequested({ prisma, redis, env, orderId: order.id });
    const offer = await prisma.offer.findFirstOrThrow({
      where: { orderId: order.id, status: 'PENDING' },
    });
    const accepted = await fetch(
      `http://127.0.0.1:${port}/api/riders/${rider.id}/offers/${offer.id}/accept`,
      {
        method: 'POST',
        headers: { Authorization: `Bearer ${rider.token}` },
      },
    );
    expect(accepted.status).toBe(200);

    const abort = new AbortController();
    const track = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/track`, {
      headers: {
        Authorization: `Bearer ${customer.token}`,
        Accept: 'text/event-stream',
      },
      signal: abort.signal,
    });
    expect(track.status).toBe(200);
    expect(track.headers.get('content-type')).toContain('text/event-stream');
    const reader = track.body!.getReader();
    const decoder = new TextDecoder();
    let raw = '';
    const started = Date.now();
    while (!raw.includes('event: snapshot') && Date.now() - started < 5000) {
      const chunk = await reader.read();
      if (chunk.value) {
        raw += decoder.decode(chunk.value, { stream: true });
      }
    }
    expect(raw).toContain('event: snapshot');

    const pickedUp = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${rider.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'PICKED_UP' }),
    });
    expect(pickedUp.status).toBe(200);

    const statusStarted = Date.now();
    while (Date.now() - statusStarted < 25_000) {
      const chunk = await Promise.race([
        reader.read(),
        new Promise<{ done: true; value: undefined }>((resolve) => {
          setTimeout(() => resolve({ done: true, value: undefined }), 500);
        }),
      ]);
      if (chunk.value) {
        raw += decoder.decode(chunk.value, { stream: true });
      }
      if (raw.includes('event: status') && raw.includes('PICKED_UP')) {
        abort.abort();
        return;
      }
    }
    abort.abort();
    throw new Error(`Timed out waiting for PICKED_UP status event. raw=${raw}`);
  }, 45_000);
});
