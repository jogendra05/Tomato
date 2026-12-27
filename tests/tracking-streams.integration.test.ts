import { randomUUID } from 'node:crypto';
import net from 'node:net';
import type { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Env } from '../src/config/env.js';
import { TRACKING_EVENTS_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { notifyOrderChanged } from '../src/modules/tracking/notify.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { publishTrackingStatus } from '../src/workers/tracking-relay.worker.js';
import {
  insertOfferedOrders,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  pretendObservedFor,
  sleep,
  startCuttableProxy,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  postOffer,
  postPing,
  postStatus,
  seedActors,
  waitFor,
  type Actor,
  type SeededActors,
} from './helpers/integration.js';
import { openStream, startApi, type RunningApi, type TrackingClient } from './helpers/streams.js';

/** What an open tracking stream shows, and when it ends. */
describe('tracking streams', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let api: RunningApi;
  let actors: SeededActors;
  let customer: Actor;
  let restaurant: Actor;
  const clients: TrackingClient[] = [];

  beforeAll(async () => {
    fixture = await openDispatchFixture(7);
    ({ prisma, redis, env } = fixture);
    api = await startApi({ prisma, redis, env });
  }, 60_000);

  afterAll(async () => {
    await api?.close();
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    actors = await seedActors(api.app, { riders: 4 });
    customer = actors.customers[0]!;
    restaurant = actors.restaurants[0]!;
    return () => {
      clients.splice(0).forEach((client) => client.leave());
    };
  });

  async function open(orderId: string, actor: Actor, on = api): Promise<TrackingClient> {
    const client = await openStream(on.url, orderId, actor.token);
    clients.push(client);
    expect(client.status).toBe(200);
    await client.waitForEvent('the snapshot', (event) => event.event === 'snapshot');
    return client;
  }

  /** A READY order that `rider` accepted, with a first location. */
  async function assigned(rider = actors.riders[0]!): Promise<string> {
    const [row] = await insertOfferedOrders(prisma, actors, [rider.id], { status: 'ACCEPTED' });
    await pingRiders(redis, [rider.id], actors.near);
    return row!.orderId;
  }

  async function ping(rider: Actor, sequence: number, on = api): Promise<void> {
    expect((await postPing(on.app, rider, actors.near, sequence)).status).toBe(200);
  }

  async function setStatus(
    actor: Actor,
    orderId: string,
    status: string,
    reason?: string,
  ): Promise<void> {
    expect((await postStatus(api.app, actor, orderId, status, reason)).status).toBe(200);
  }

  const publishStatus = (
    orderId: string,
    status: string,
    sequence: number,
    riderId: string | null = null,
  ): Promise<number> =>
    redis.publish(
      TRACKING_EVENTS_CHANNEL,
      JSON.stringify({
        type: 'status',
        order_id: orderId,
        status,
        dispatch_status: riderId ? 'ASSIGNED' : 'QUEUED',
        assigned_rider_id: riderId,
        sequence,
      }),
    );

  it('applies only states with a higher sequence', async () => {
    const [orderId] = await insertReadyOrders(prisma, actors, 1);
    const client = await open(orderId!, customer);
    await publishStatus(orderId!, 'ACCEPTED', 3);
    await publishStatus(orderId!, 'PLACED', 1);
    await publishStatus(orderId!, 'ACCEPTED', 3);
    await publishStatus(orderId!, 'READY', 5);
    await publishStatus(orderId!, 'ACCEPTED', 4);
    await publishStatus(orderId!, 'READY', 7);
    await client.waitForEvent('the last state', (event) => event.data.sequence === 7);
    expect(client.ofType('status').map((event) => event.data.sequence)).toEqual([3, 5, 7]);
    expect(client.ofType('status').map((event) => event.id)).toEqual(['3', '5', '7']);
  });

  it('keeps 60 orders apart and in order while updates repeat and riders move', async () => {
    const crowd = await seedActors(api.app, { riders: 60 });
    const riders = new Map(crowd.riders.map((rider) => [rider.id, rider]));
    const rows = await insertOfferedOrders(prisma, crowd, [...riders.keys()], {
      status: 'ACCEPTED',
    });
    await pingRiders(redis, [...riders.keys()], crowd.near);
    const streams = await Promise.all(
      rows.map(async (row) => ({ row, client: await open(row.orderId, crowd.customers[0]!) })),
    );

    let running = true;
    const orderIds = rows.map((row) => row.orderId);
    const noise = (async () => {
      while (running) {
        // What the relay does for repeated and late Kafka events.
        await publishTrackingStatus({ prisma, redis, orderIds });
        await pingRiders(redis, [...riders.keys()], crowd.near);
      }
    })();
    for (const status of ['PICKED_UP', 'DELIVERED']) {
      await Promise.all(
        rows.map((row) => setStatus(riders.get(row.riderId)!, row.orderId, status)),
      );
    }
    await Promise.all(streams.map(({ client }) => client.waitForEnd(10_000)));
    running = false;
    await noise;

    for (const { row, client } of streams) {
      const states = client.ofType('status');
      expect(states.at(-1)!.data.status).toBe('DELIVERED');
      expect(states.map((event) => event.data.sequence)).toEqual(
        [...new Set(states.map((event) => event.data.sequence!))].sort((a, b) => a - b),
      );
      expect(client.events.every((event) => event.data.order_id === row.orderId)).toBe(true);
      expect(new Set(client.ofType('location').map((event) => event.data.rider_id))).toEqual(
        new Set([row.riderId]),
      );
      const end = client.events.findIndex((event) => event.data.status === 'DELIVERED');
      expect(client.events.slice(end).filter((event) => event.event === 'location')).toEqual([]);
    }
    expect(api.hub.subscriberCount()).toBe(0);
  }, 40_000);

  describe('a finished order', () => {
    async function expectNoLocationAnywhere(orderId: string, status: string): Promise<void> {
      for (const actor of [customer, restaurant]) {
        const late = await open(orderId, actor);
        await late.waitForEnd();
        expect(late.events).toHaveLength(1);
        expect(late.events[0]!.data).toMatchObject({
          status,
          rider_location: null,
          location_fresh: false,
          last_seen_age_seconds: null,
          eta_minutes: null,
        });
      }
      const read = await request(api.app)
        .get(`/api/orders/${orderId}`)
        .set('Authorization', `Bearer ${customer.token}`);
      expect(read.body).toMatchObject({ status, eta_minutes: null, estimated_delivery_at: null });
      const asked = await request(api.app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${customer.token}`)
        .send({ order_id: orderId, question: 'Where is my rider?' });
      expect(asked.status).toBe(200);
      expect(asked.body.facts).toMatchObject({ status, rider_location: null, eta_minutes: null });
      expect(asked.body.answer).toBe(`Your order is ${status}.`);
      expect(JSON.stringify([read.body, asked.body])).not.toContain(String(actors.near.lat));
    }

    it('ends its streams at DELIVERED and never shows the rider again', async () => {
      const rider = actors.riders[0]!;
      const orderId = await assigned(rider);
      const watching = await Promise.all(
        [customer, restaurant, rider].map((a) => open(orderId, a)),
      );
      await setStatus(rider, orderId, 'PICKED_UP');
      await ping(rider, 1000);
      for (const client of watching) {
        await client.waitForEvent('a live location', (event) => event.data.sequence === 1000);
      }
      await setStatus(rider, orderId, 'DELIVERED');
      await ping(rider, 1001);
      for (const client of watching) {
        await client.waitForEnd();
        expect(client.events.at(-1)!.event).not.toBe('location');
        expect(client.ofType('status').at(-1)!.data.status).toBe('DELIVERED');
        expect(client.events.some((event) => event.data.sequence === 1001)).toBe(false);
      }
      expect(api.hub.subscriberCount()).toBe(0);
      await expectNoLocationAnywhere(orderId, 'DELIVERED');

      // The history stays: only live sharing has ended.
      const history = await prisma.orderEvent.findMany({ where: { orderId } });
      expect(history.map((event) => event.eventType).sort()).toEqual([
        'order.delivered',
        'order.picked_up',
      ]);
      expect(await prisma.offer.count({ where: { orderId, status: 'COMPLETED' } })).toBe(1);
    });

    it('ends its streams at CANCELLED, for the former rider as well', async () => {
      const rider = actors.riders[0]!;
      const orderId = await assigned(rider);
      const watching = await Promise.all(
        [customer, restaurant, rider].map((a) => open(orderId, a)),
      );
      await setStatus(restaurant, orderId, 'CANCELLED', 'Kitchen closed');
      await ping(rider, 1000);
      for (const client of watching) {
        await client.waitForEnd();
        expect(client.ofType('status').at(-1)!.data).toMatchObject({
          status: 'CANCELLED',
          assigned_rider_id: null,
        });
        expect(client.ofType('location')).toEqual([]);
      }
      await expectNoLocationAnywhere(orderId, 'CANCELLED');
    });
  });

  describe('a reassigned order', () => {
    /** The rider goes silent, the worker clears the assignment, and `next` takes the order. */
    async function handOver(orderId: string, from: Actor, next: Actor): Promise<void> {
      await pretendObservedFor(redis, 600);
      await pretendLastSeen(redis, [from.id], 120);
      expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(1);
      await pingRiders(redis, [next.id], actors.near);
      await handleDispatchRequested({ prisma, redis, env, orderId });
      const offer = await prisma.offer.findFirstOrThrow({ where: { orderId, status: 'PENDING' } });
      expect(offer.riderId).toBe(next.id);
      expect((await postOffer(api.app, next, offer.id, 'accept')).status).toBe(200);
    }

    it('ends the stream of each former rider and follows only the current one', async () => {
      const riders = actors.riders;
      const orderId = await assigned(riders[0]!);
      const watching = await open(orderId, customer);
      let sequence = 5000;
      for (const [index, rider] of riders.slice(0, 3).entries()) {
        const own = await open(orderId, rider);
        const next = riders[index + 1]!;
        await handOver(orderId, rider, next);
        await own.waitForEnd();
        expect(JSON.stringify(own.events)).not.toContain(next.id);

        await watching.waitForEvent(
          'the new rider',
          (event) => event.event === 'status' && event.data.assigned_rider_id === next.id,
        );
        // Each rider counts for themselves, so the new one starts below the former one.
        sequence -= 1000;
        await ping(next, sequence);
        await watching.waitForEvent(
          'the position of the new rider',
          (event) => event.data.rider_id === next.id && event.data.sequence === sequence,
        );
        await ping(rider, 9000 + index);
        const denied = await openStream(api.url, orderId, rider.token);
        expect(denied.status).toBe(403);
      }
      await sleep(200);

      let current: string | null = riders[0]!.id;
      for (const event of watching.events) {
        if (event.event === 'location') {
          expect(event.data.rider_id).toBe(current);
        } else if (event.data.assigned_rider_id !== undefined) {
          current = event.data.assigned_rider_id;
        }
      }
      expect(current).toBe(riders[3]!.id);
      expect(watching.events.some((event) => event.data.sequence! >= 9000)).toBe(false);
    }, 30_000);

    it('shows the new rider at once when two changes arrive as one', async () => {
      const [first, second] = actors.riders;
      const orderId = await assigned(first);
      await ping(first!, 1000);
      const client = await open(orderId, customer);
      const former = await open(orderId, first!);
      await ping(second!, 2);
      await publishStatus(orderId, 'READY', 9, second!.id);
      await client.waitForEvent(
        'the last known position',
        (event) => event.data.rider_id === second!.id && event.data.sequence === 2,
      );
      await ping(second!, 3);
      await client.waitForEvent('the next position', (event) => event.data.sequence === 3);
      await former.waitForEnd();
      expect(JSON.stringify(former.events)).not.toContain(second!.id);
    });
  });

  it('ends when the token expires', async () => {
    const orderId = await assigned();
    const token = await signAccessToken({ userId: customer.id, role: 'CUSTOMER' }, env, 2);
    const openedAt = Date.now();
    const client = await open(orderId, { id: customer.id, token });
    await client.waitForEnd();
    expect(Date.now() - openedAt).toBeLessThan(3000);
    await waitFor('the subscription to go', async () => api.hub.subscriberCount() === 0);
    expect((await openStream(api.url, orderId, token)).status).toBe(401);
  });

  /** Holds the snapshot after it was read, until `release`. */
  function holdSnapshots(): { prisma: PrismaClient; held: () => number; release: () => void } {
    let release = (): void => undefined;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    let held = 0;
    const holding = new Proxy(prisma, {
      get(target, property) {
        if (property !== '$queryRaw') {
          return Reflect.get(target, property) as unknown;
        }
        return async (...query: Parameters<PrismaClient['$queryRaw']>) => {
          const rows = await target.$queryRaw(...query);
          held += 1;
          await released;
          return rows;
        };
      },
    });
    return { prisma: holding, held: () => held, release: () => release() };
  }

  it('sends what changed while the snapshot was being read', async () => {
    const rider = actors.riders[0]!;
    const [row] = await insertOfferedOrders(prisma, actors, [rider.id], { status: 'PENDING' });
    const hold = holdSnapshots();
    const slow = await startApi({ prisma: hold.prisma, redis, env });
    try {
      const opening = openStream(slow.url, row!.orderId, customer.token);
      await waitFor('the snapshot to be read', async () => hold.held() === 1);
      expect((await postOffer(api.app, rider, row!.offerId, 'accept')).status).toBe(200);
      await publishTrackingStatus({ prisma, redis, orderIds: [row!.orderId] });
      await ping(rider, 50);
      await sleep(100);
      hold.release();
      const client = await opening;
      clients.push(client);
      await client.waitForEvent('the position', (event) => event.data.sequence === 50);
      expect(client.events[0]!.data.assigned_rider_id).toBeNull();
      expect(client.ofType('status')[0]!.data.assigned_rider_id).toBe(rider.id);
      await ping(rider, 51);
      await client.waitForEvent('the next position', (event) => event.data.sequence === 51);
    } finally {
      await slow.close();
    }
  });

  /** A hub whose reads of changed orders wait or fail on request. */
  async function startWithReads(): Promise<{
    remote: RunningApi;
    reads: { mode: 'work' | 'wait' | 'fail'; waiting: number; failed: number };
  }> {
    const reads = { mode: 'work' as 'work' | 'wait' | 'fail', waiting: 0, failed: 0 };
    const controlled = new Proxy(prisma, {
      get(target, property) {
        if (property !== '$queryRaw') {
          return Reflect.get(target, property) as unknown;
        }
        return async (...query: Parameters<PrismaClient['$queryRaw']>) => {
          if (reads.mode === 'fail') {
            reads.failed += 1;
            throw new Error('PostgreSQL does not answer');
          }
          if (reads.mode === 'wait') {
            reads.waiting += 1;
            await waitFor('the read to go on', async () => reads.mode !== 'wait');
          }
          return await target.$queryRaw(...query);
        };
      },
    });
    return { remote: await startApi({ prisma: controlled, redis, env }), reads };
  }

  describe('while the state of an order is being read again', () => {
    it.each(['wait', 'fail'] as const)(
      'shows no position until it is known, then the newest one (reads %s)',
      async (mode) => {
        const rider = actors.riders[0]!;
        const orderId = await assigned(rider);
        const { remote, reads } = await startWithReads();
        try {
          const client = await open(orderId, customer, remote);
          reads.mode = mode;
          await setStatus(rider, orderId, 'PICKED_UP');
          await waitFor('the read', async () => reads.waiting + reads.failed > 0);
          for (const sequence of [101, 102, 103]) {
            await ping(rider, sequence);
          }
          await sleep(200);
          expect(client.events.map((event) => event.event)).toEqual(['snapshot']);

          reads.mode = 'work';
          await client.waitForEvent('the newest position', (event) => event.data.sequence === 103);
          expect(
            client.events
              .filter((event) => event.event !== 'eta')
              .map((event) => event.data.status ?? event.data.sequence),
          ).toEqual(['READY', 'PICKED_UP', 103]);
          await ping(rider, 104);
          await client.waitForEvent('the next position', (event) => event.data.sequence === 104);
        } finally {
          reads.mode = 'work';
          await remote.close();
        }
      },
      15_000,
    );

    it('never shows a position that arrived after the delivery', async () => {
      const rider = actors.riders[0]!;
      const orderId = await assigned(rider);
      await setStatus(rider, orderId, 'PICKED_UP');
      const { remote, reads } = await startWithReads();
      try {
        const client = await open(orderId, customer, remote);
        reads.mode = 'fail';
        await setStatus(rider, orderId, 'DELIVERED');
        await waitFor('the failed read', async () => reads.failed > 0);
        await ping(rider, 101);
        await ping(rider, 102);
        reads.mode = 'work';
        await client.waitForEnd();
        expect(client.ofType('location')).toEqual([]);
        expect(client.ofType('status').map((event) => event.data.status)).toEqual(['DELIVERED']);
      } finally {
        reads.mode = 'work';
        await remote.close();
      }
    }, 15_000);

    it('does not show the former rider after a reassignment', async () => {
      const [first, second] = actors.riders;
      const orderId = await assigned(first);
      const { remote, reads } = await startWithReads();
      try {
        const client = await open(orderId, customer, remote);
        reads.mode = 'wait';
        await prisma.offer.updateMany({ where: { orderId }, data: { status: 'CANCELLED' } });
        await prisma.order.update({
          where: { id: orderId },
          data: { assignedRiderId: second!.id },
        });
        await prisma.orderEvent.create({
          data: { orderId, sequence: 1, eventType: 'dispatch.offer_accepted', payload: {} },
        });
        notifyOrderChanged(redis, orderId);
        await waitFor('the read', async () => reads.waiting > 0);
        await ping(second!, 7);
        await ping(first!, 101);
        reads.mode = 'work';
        await client.waitForEvent('the new rider', (e) => e.data.rider_id === second!.id);
        await sleep(200);
        expect(client.ofType('location').map((event) => event.data.sequence)).toEqual([7]);
      } finally {
        reads.mode = 'work';
        await remote.close();
      }
    });
  });

  it('shows at once that dispatch waits for a rider or gave up', async () => {
    const [orderId] = await insertReadyOrders(prisma, actors, 1);
    const client = await open(orderId!, customer);
    await handleDispatchRequested({ prisma, redis, env, orderId: orderId! });
    await client.waitForEvent(
      'WAITING_FOR_RIDER',
      (event) => event.data.dispatch_status === 'WAITING_FOR_RIDER',
      2000,
    );
    await prisma.order.update({
      where: { id: orderId! },
      data: { dispatchAttemptCount: env.DISPATCH_MAX_RETRIES },
    });
    await handleDispatchRequested({ prisma, redis, env, orderId: orderId! });
    const gaveUp = await client.waitForEvent(
      'EXHAUSTED',
      (event) => event.data.dispatch_status === 'EXHAUSTED',
      2000,
    );
    expect(gaveUp.data.status).toBe('READY');
    expect(client.ended()).toBe(false);
  });

  it('leaves nothing behind when clients go before their snapshot is ready', async () => {
    const orderId = await assigned();
    const heartbeatMs = 17_000;
    const started = vi.spyOn(globalThis, 'setInterval');
    const stopped = vi.spyOn(globalThis, 'clearInterval');
    for (const held of [true, false]) {
      const hold = holdSnapshots();
      const slow = await startApi({
        prisma: hold.prisma,
        redis,
        env: { ...env, SSE_HEARTBEAT_SECONDS: heartbeatMs / 1000 },
      });
      try {
        if (!held) {
          hold.release();
        }
        const gone = await Promise.all(
          Array.from({ length: 50 }, async (_, index) => {
            const socket = net.connect(slow.port, '127.0.0.1');
            socket.on('error', () => undefined);
            socket.write(
              `GET /api/orders/${orderId}/track HTTP/1.1\r\nHost: test\r\n` +
                `Authorization: Bearer ${customer.token}\r\n\r\n`,
            );
            if (held) {
              await waitFor('the snapshots to be read', async () => hold.held() > index);
            } else {
              await sleep(index % 25);
            }
            socket.destroy();
          }),
        );
        expect(gone).toHaveLength(50);
        await sleep(200);
        hold.release();
        await waitFor('no subscriber to be left', async () => slow.hub.subscriberCount() === 0);
        await sleep(200);
        expect(slow.hub.subscriberCount()).toBe(0);
        const beats = started.mock.calls.flatMap(([, ms], index) =>
          ms === heartbeatMs ? [started.mock.results[index]!.value as unknown] : [],
        );
        const cleared = new Set<unknown>(stopped.mock.calls.map(([timer]) => timer));
        expect(beats.filter((timer) => !cleared.has(timer))).toEqual([]);
      } finally {
        hold.release();
        await slow.close();
      }
    }
  }, 30_000);

  it('drops a client that never reads, and keeps one that does', async () => {
    const rider = actors.riders[0]!;
    const orderId = await assigned(rider);
    const reading = await open(orderId, customer);
    const stuck = net.connect(api.port, '127.0.0.1');
    stuck.on('error', () => undefined);
    stuck.pause();
    stuck.write(
      `GET /api/orders/${orderId}/track HTTP/1.1\r\nHost: test\r\n` +
        `Authorization: Bearer ${customer.token}\r\n\r\n`,
    );
    await waitFor('both streams', async () => api.hub.subscriberCount(orderId) === 2);

    let sequence = 10_000;
    const deadline = Date.now() + 30_000;
    while (api.hub.subscriberCount(orderId) === 2 && Date.now() < deadline) {
      const pipeline = redis.pipeline();
      for (let index = 0; index < 100; index += 1) {
        sequence += 1;
        pipeline.publish(
          TRACKING_EVENTS_CHANNEL,
          JSON.stringify({
            rider_id: rider.id,
            lat: actors.near.lat,
            lng: actors.near.lng,
            sequence,
            received_at_ms: Date.now(),
          }),
        );
      }
      await pipeline.exec();
      const reached = sequence;
      await reading.waitForEvent(
        'the last position',
        () => reading.events.at(-1)!.data.sequence! >= reached,
      );
      reading.events.splice(0, reading.events.length - 1);
    }
    expect(api.hub.subscriberCount(orderId)).toBe(1);
    expect(reading.ended()).toBe(false);
    stuck.destroy();
  }, 40_000);

  describe('with an unreliable Redis connection', () => {
    it('repairs what was missed once it is subscribed again', async () => {
      const rows = await insertOfferedOrders(
        prisma,
        actors,
        actors.riders.map((rider) => rider.id),
        { status: 'ACCEPTED' },
      );
      const proxy = await startCuttableProxy(fixture.redisUrl);
      const flaky = new Redis(proxy.url, { maxRetriesPerRequest: 1 });
      flaky.on('error', () => undefined);
      const remote = await startApi({ prisma, redis: flaky, env });
      try {
        const streams = await Promise.all(rows.map((row) => open(row.orderId, customer, remote)));
        proxy.cut();
        for (const [index, row] of rows.entries()) {
          await setStatus(actors.riders[index]!, row.orderId, 'PICKED_UP');
          if (index > 0) {
            await setStatus(actors.riders[index]!, row.orderId, 'DELIVERED');
          }
        }
        await sleep(300);
        expect(streams.flatMap((client) => client.ofType('status'))).toEqual([]);
        proxy.restore();
        await streams[0]!.waitForEvent('PICKED_UP', (e) => e.data.status === 'PICKED_UP', 10_000);
        expect(streams[0]!.ended()).toBe(false);
        for (const client of streams.slice(1)) {
          await client.waitForEnd(10_000);
          expect(client.ofType('status').at(-1)!.data.status).toBe('DELIVERED');
        }
        // The subscription works again, not only the repair.
        await setStatus(actors.riders[0]!, rows[0]!.orderId, 'DELIVERED');
        await streams[0]!.waitForEnd();
      } finally {
        await remote.close();
        flaky.disconnect();
        await proxy.close();
      }
    }, 30_000);

    it('withdraws the ETA of a silent rider while Redis is down', async () => {
      const orderId = await assigned();
      const proxy = await startCuttableProxy(fixture.redisUrl);
      const flaky = new Redis(proxy.url, { maxRetriesPerRequest: 1 });
      flaky.on('error', () => undefined);
      const remote = await startApi({
        prisma,
        redis: flaky,
        env: { ...env, RIDER_OFFLINE_SECONDS: 2 },
      });
      try {
        const client = await open(orderId, customer, remote);
        expect(client.events[0]!.data.eta_minutes).not.toBeNull();
        proxy.cut();
        const withdrawn = await client.waitForEvent('the ETA to go', (e) => e.event === 'eta');
        expect(withdrawn.data.eta_minutes).toBeNull();
      } finally {
        await remote.close();
        flaky.disconnect();
        await proxy.close();
      }
    }, 20_000);
  });

  it('reads neither Redis nor PostgreSQL for a stream in which nothing happens', async () => {
    const client = await open(await assigned(), customer);
    const reads = [
      vi.spyOn(redis, 'hgetall'),
      vi.spyOn(redis, 'zscore'),
      vi.spyOn(prisma, '$queryRaw'),
    ];
    await sleep(2500);
    expect(reads.map((read) => read.mock.calls.length)).toEqual([0, 0, 0]);
    expect(client.ended()).toBe(false);
  });

  it('reaches the streams of every API process, whichever one took the change', async () => {
    const other = await startApi({ prisma, redis, env });
    try {
      const rider = actors.riders[0]!;
      const orderId = await assigned(rider);
      const streams = [await open(orderId, customer), await open(orderId, restaurant, other)];
      await ping(rider, 70);
      expect((await postStatus(other.app, rider, orderId, 'PICKED_UP')).status).toBe(200);
      for (const client of streams) {
        await client.waitForEvent('the position', (event) => event.data.sequence === 70);
        await client.waitForEvent('PICKED_UP', (event) => event.data.status === 'PICKED_UP');
      }
      await setStatus(rider, orderId, 'DELIVERED');
      await Promise.all(streams.map((client) => client.waitForEnd()));
      expect(streams.map((client) => client.ofType('status').length)).toEqual([2, 2]);
      expect(other.hub.subscriberCount() + api.hub.subscriberCount()).toBe(0);
    } finally {
      await other.close();
    }
  });

  it('answers HEAD with the headers only and opens no stream', async () => {
    const [orderId] = await insertReadyOrders(prisma, actors, 1);
    const head = (id: string): Promise<Response> =>
      fetch(`${api.url}/api/orders/${id}/track`, {
        method: 'HEAD',
        headers: { authorization: `Bearer ${customer.token}` },
        signal: AbortSignal.timeout(3000),
      });
    const response = await head(orderId!);
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('text/event-stream');
    expect(await response.text()).toBe('');
    expect((await head(randomUUID())).status).toBe(404);
  });

  it('refuses a stream for an unknown order and leaves no subscriber', async () => {
    expect((await openStream(api.url, randomUUID(), customer.token)).status).toBe(404);
    expect(api.hub.subscriberCount()).toBe(0);
  });
});
