import { execFile } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import type { PrismaClient } from '@prisma/client';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { SimulationReport } from '../scripts/simulation.js';
import { createApp } from '../src/app.js';
import { insertOutboxEvent } from '../src/modules/orders/outbox.js';
import {
  expectLoadsIntact,
  insertReadyOrders,
  openDispatchFixture,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { runSimulator } from './helpers/fake-api.js';
import {
  createOrderUntil,
  requireTestEnv,
  seedActors,
  signWebhook,
  uniqueNear,
  waitFor,
  type Actor,
} from './helpers/integration.js';
import {
  isAlive,
  isolatedProcessEnv,
  repoRoot,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';
import { getLowPort, openStream } from './helpers/streams.js';

const WORKER_READY = 'Outbox relay, dispatch, and tracking are active';

/** The built API and worker as separate processes, with real PostgreSQL, Redis and Kafka. */
describe('running system', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let port: number;
  let url: string;
  let workerTmp: string;
  const running = new Set<ProcessHandle>();

  beforeAll(async () => {
    fixture = await openDispatchFixture(1);
    ({ prisma } = fixture);
    workerTmp = mkdtempSync(path.join(tmpdir(), 'tomato-worker-'));
  }, 60_000);

  afterAll(async () => {
    rmSync(workerTmp, { recursive: true, force: true });
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await fixture.redis.flushdb();
    port = await getLowPort();
    url = `http://127.0.0.1:${port}`;
    return async () => {
      await Promise.all([...running].map((handle) => stop(handle)));
    };
  });

  const processEnv = (overrides: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv =>
    isolatedProcessEnv({
      PORT: String(port),
      DATABASE_URL: fixture.databaseUrl,
      DIRECT_URL: fixture.databaseUrl,
      REDIS_URL: fixture.redisUrl,
      KAFKA_BROKERS: requireTestEnv('TOMATO_TEST_KAFKA_BROKERS'),
      EVAL_ACTORS_ENABLED: 'true',
      WORKER_IDLE_POLL_SECONDS: '1',
      ...overrides,
    });

  async function start(
    entry: 'api.js' | 'worker.js',
    overrides: NodeJS.ProcessEnv = {},
  ): Promise<ProcessHandle> {
    const isApi = entry === 'api.js';
    const handle = startDistProcess(
      entry,
      processEnv(isApi ? overrides : { TMPDIR: workerTmp, ...overrides }),
    );
    running.add(handle);
    await waitForOutput(handle, isApi ? 'API process listening' : WORKER_READY, 60_000);
    return handle;
  }

  /** Returns how long the process needed. */
  async function stop(handle: ProcessHandle, signal: NodeJS.Signals = 'SIGTERM'): Promise<number> {
    const started = Date.now();
    if (isAlive(handle.child)) {
      handle.child.kill(signal);
      await waitForExit(handle.child, 10_000);
    }
    running.delete(handle);
    return Date.now() - started;
  }

  async function call<T = Record<string, unknown>>(
    route: string,
    options: {
      actor?: Actor;
      body?: unknown;
      method?: string;
      headers?: Record<string, string>;
    } = {},
  ): Promise<T> {
    const { actor, body } = options;
    const response = await fetch(`${url}${route}`, {
      method: options.method ?? (body === undefined ? 'GET' : 'POST'),
      headers: {
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
        ...(actor ? { Authorization: `Bearer ${actor.token}` } : {}),
        ...options.headers,
      },
      ...(body === undefined
        ? {}
        : { body: typeof body === 'string' ? body : JSON.stringify(body) }),
    });
    const answer = (await response.json()) as T;
    expect({ route, status: response.status, answer }).toMatchObject({ status: 200 });
    return answer;
  }

  it('takes an order from placement to the final support answer', async () => {
    await start('api.js');
    await start('worker.js');
    const near = uniqueNear();
    const actors = await call<Record<'riders' | 'restaurants' | 'customers', Actor[]>>(
      '/api/eval/actors',
      { body: { riders: 1, restaurants: 1, customers: 1, near, rider_capacity: 1 } },
    );
    const rider = actors.riders[0]!;
    const restaurant = actors.restaurants[0]!;
    const customer = actors.customers[0]!;
    const menu = await call<{ items: Array<{ id: string }> }>(
      `/api/restaurants/${restaurant.id}/menu`,
    );
    const order = await call<{ id: string; total: number }>('/api/orders', {
      actor: customer,
      headers: { 'Idempotency-Key': 'lifecycle-1' },
      body: {
        restaurant_id: restaurant.id,
        items: [{ menu_item_id: menu.items[0]!.id, quantity: 1 }],
        delivery_address: { line1: 'Lifecycle Road', lat: near.lat + 0.01, lng: near.lng },
      },
    });
    const stream = await openStream(url, order.id, customer.token);
    await stream.waitForEvent('the snapshot', (event) => event.data.status === 'PLACED');

    const webhook = JSON.stringify({
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await call('/api/payments/webhook', {
      body: webhook,
      headers: { 'X-Signature': signWebhook('test-webhook-secret', webhook) },
    });
    const setStatus = (actor: Actor, status: string) =>
      call(`/api/orders/${order.id}/status`, { actor, body: { status } });
    const ping = (sequence: number) =>
      call(`/api/riders/${rider.id}/location`, {
        actor: rider,
        body: { lat: near.lat + sequence * 0.0001, lng: near.lng, sequence },
      });
    await ping(1);
    await setStatus(restaurant, 'ACCEPTED');
    await setStatus(restaurant, 'READY');
    const offer = await waitFor('the offer', async () => {
      const { offers } = await call<{ offers: Array<{ offer_id: string; order_id: string }> }>(
        `/api/riders/${rider.id}/offers`,
        { actor: rider },
      );
      return offers.find((entry) => entry.order_id === order.id);
    });
    await call(`/api/riders/${rider.id}/offers/${offer.offer_id}/accept`, {
      actor: rider,
      method: 'POST',
    });
    await stream.waitForEvent('the rider', (event) => event.data.assigned_rider_id === rider.id);
    await ping(2);
    await stream.waitForEvent(
      'the position',
      (event) => event.event === 'location' && event.data.sequence === 2,
    );
    await setStatus(rider, 'PICKED_UP');
    await setStatus(rider, 'DELIVERED');
    await stream.waitForEnd();
    await ping(3);

    // Each state in order, whatever the hints and Kafka repeated. The last ones may be merged.
    const states = stream.ofType('status');
    const sequences = states.map((event) => event.data.sequence!);
    expect(sequences).toEqual([...new Set(sequences)].sort((a, b) => a - b));
    expect(states.at(-1)!.data.status).toBe('DELIVERED');
    expect(stream.events.some((event) => event.data.sequence === 3 && event.data.lat)).toBe(false);
    const support = await call<{ answer: string; facts: object }>('/api/support/ask', {
      actor: customer,
      body: { order_id: order.id, question: 'Where is my order?' },
    });
    expect(support.answer).toBe('Your order is DELIVERED.');
    expect(support.facts).toMatchObject({ status: 'DELIVERED', rider_location: null });
    await expectLoadsIntact(prisma);
  }, 60_000);

  it('passes the simulator, whose counters equal the database', async () => {
    await start('api.js');
    await start('worker.js');
    const before = new Date();
    const run = await runSimulator(url, 'test-webhook-secret', {
      orders: 8,
      riders: 6,
      restaurants: 2,
      customers: 3,
      capacity: 2,
      duration: 2,
      settle: 40,
      ping: 1,
    });
    const report = JSON.parse(run.stdout) as SimulationReport;
    expect({ code: run.code, violations: report.violations }).toEqual({ code: 0, violations: [] });
    const orders = await prisma.order.findMany({
      where: { createdAt: { gte: before } },
      include: { offers: { where: { acceptedAt: { not: null } } } },
    });
    const count = (matches: (order: (typeof orders)[number]) => boolean): number =>
      orders.filter(matches).length;
    expect(report.orders).toEqual({
      requested: 8,
      created: orders.length,
      paid: count((order) => order.paymentStatus === 'SUCCEEDED'),
      accepted: count((order) => order.acceptedAt !== null),
      ready: count((order) => order.readyAt !== null),
      assigned: count((order) => order.assignedRiderId !== null),
      picked_up: count((order) => order.pickedUpAt !== null),
      delivered: count((order) => order.status === 'DELIVERED'),
      failed: 0,
      pending: 0,
    });
    expect(report.duplicate_assignments).toBe(count((order) => order.offers.length > 1));
    await expectLoadsIntact(prisma);
  }, 90_000);

  it('continues retries and deadlines after the worker was killed', async () => {
    const env = { ...fixture.env, RESTAURANT_ACCEPT_TIMEOUT_SECONDS: 2 };
    const app = createApp({ ...fixture, env });
    const actors = await seedActors(app);
    const overrides = { DISPATCH_RETRY_DELAYS_SECONDS: '1,2,1' };
    const [lonely] = (await insertReadyOrders(prisma, actors, 1)) as [string];
    await prisma.$transaction((tx) =>
      insertOutboxEvent(tx, {
        aggregateId: lonely,
        eventType: 'dispatch.requested',
        payload: { order_id: lonely },
      }),
    );
    const paid = await createOrderUntil(app, env, actors, 'PAID');
    const readOrder = (id: string) => prisma.order.findUniqueOrThrow({ where: { id } });

    const first = await start('worker.js', overrides);
    await waitFor(
      'the first search',
      async () => (await readOrder(lonely)).dispatchAttemptCount >= 1,
    );
    await stop(first, 'SIGKILL');
    expect((await readOrder(lonely)).dispatchAttemptCount).toBeLessThan(3);

    await start('worker.js', overrides);
    await waitFor(
      'both orders to need an operator',
      async () =>
        (await readOrder(lonely)).opsAttentionReason === 'DISPATCH_EXHAUSTED' &&
        (await readOrder(paid.id)).opsAttentionReason === 'RESTAURANT_TIMEOUT',
      50_000,
    );
    expect(await readOrder(lonely)).toMatchObject({
      dispatchStatus: 'EXHAUSTED',
      dispatchAttemptCount: 3,
    });
    expect(await readOrder(paid.id)).toMatchObject({ status: 'PLACED', refundRequired: true });
    // One search and three retries, before and after the kill together.
    expect(
      await prisma.outboxEvent.count({
        where: { aggregateId: lonely, eventType: 'dispatch.requested' },
      }),
    ).toBe(4);

    const redrive = async (...args: string[]): Promise<unknown> => {
      const { stdout } = await promisify(execFile)(
        process.execPath,
        [path.join(repoRoot, 'dist/cli/redrive-order.js'), ...args],
        { env: processEnv() },
      );
      return JSON.parse(stdout) as unknown;
    };
    const listed = (await redrive('--list')) as { orders: Array<{ order_id: string }> };
    expect(listed.orders.map((order) => order.order_id).sort()).toEqual([lonely, paid.id].sort());
    expect(await redrive('--order-id', paid.id)).toMatchObject({ result: 'ACCEPTANCE_REOPENED' });
    expect(await redrive('--order-id', lonely)).toMatchObject({ result: 'DISPATCH_QUEUED' });
    await expect(redrive('--order-id', lonely)).rejects.toMatchObject({
      code: 1,
      stdout: expect.stringContaining('NOTHING_TO_DO') as string,
    });
  }, 120_000);

  it('has a worker health file only while all jobs run', async () => {
    const file = path.join(workerTmp, 'tomato-worker.alive');
    const waiting = startDistProcess(
      'worker.js',
      processEnv({ TMPDIR: workerTmp, KAFKA_BROKERS: '127.0.0.1:1' }),
    );
    running.add(waiting);
    await waitForOutput(waiting, 'Kafka topic bootstrap failed', 30_000);
    expect(existsSync(file)).toBe(false);
    await stop(waiting);

    const worker = await start('worker.js');
    await waitFor('the health file', async () => existsSync(file), 2000);
    await stop(worker);
    expect(existsSync(file)).toBe(false);
  }, 120_000);

  it('stops the API within two seconds although streams are open', async () => {
    const api = await start('api.js');
    const actors = await seedActors(createApp(fixture));
    const [orderId] = await insertReadyOrders(prisma, actors, 1);
    const streams = await Promise.all(
      Array.from({ length: 5 }, () => openStream(url, orderId!, actors.customers[0]!.token)),
    );
    expect(await stop(api)).toBeLessThan(2000);
    expect(api.child.exitCode).toBe(0);
    await Promise.all(streams.map((stream) => stream.waitForEnd(1000)));
  }, 30_000);

  it('says why it could not start, without secrets', async () => {
    const taken = net.createServer();
    await new Promise<void>((resolve) => {
      taken.listen(port, resolve);
    });
    try {
      const api = startDistProcess('api.js', processEnv());
      running.add(api);
      expect((await waitForExit(api.child, 10_000)).code).toBe(1);
      expect(api.stderr).toContain(`EADDRINUSE port ${port}`);
      expect(api.stdout + api.stderr).not.toContain('tomato:tomato');
    } finally {
      taken.close();
    }
  }, 20_000);
});
