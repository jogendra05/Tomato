import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { wakeWaitingOrders } from '../src/modules/dispatch/wake-waiting.js';
import {
  expectLoadsIntact,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  postOffer,
  postPing,
  postStatus,
  seedActors,
  waitFor,
  type SeededActors,
} from './helpers/integration.js';

/** A rider who comes online or gets a free place is offered waiting orders at once. */
describe('waking waiting orders', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;

  beforeAll(async () => {
    fixture = await openDispatchFixture(9);
    ({ prisma, redis, env } = fixture);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    actors = await seedActors(app, { riders: 2 });
  });

  const readOrder = (id: string) => prisma.order.findUniqueOrThrow({ where: { id } });
  const offersOf = (orderId: string) => prisma.offer.findMany({ where: { orderId } });

  /** The unsent retry of an order, which must be its only one. */
  async function pending(orderId: string) {
    const events = await prisma.outboxEvent.findMany({
      where: { aggregateId: orderId, eventType: 'dispatch.requested', publishedAt: null },
    });
    expect(events).toHaveLength(1);
    const event = events[0]!;
    const { retry_at, early } = (
      event.payload as { payload: { retry_at?: string; early?: boolean } }
    ).payload;
    return { id: event.id, retryAt: retry_at, early, due: event.availableAt <= new Date() };
  }

  /** Handles the pending retry, as the relay and the worker would. */
  async function handlePending(orderId: string): Promise<void> {
    const { id, retryAt, early } = await pending(orderId);
    await prisma.outboxEvent.update({ where: { id }, data: { publishedAt: new Date() } });
    await handleDispatchRequested({ prisma, redis, env, orderId, eventId: id, retryAt, early });
  }

  /** READY orders for which one search has found nobody, the longest waiting first. */
  async function waitingOrders(count: number): Promise<string[]> {
    const ids = await insertReadyOrders(prisma, actors, count);
    for (const [index, id] of ids.entries()) {
      await prisma.order.update({
        where: { id },
        data: { readyAt: new Date(Date.now() - (count - index) * 60_000) },
      });
      await handleDispatchRequested({ prisma, redis, env, orderId: id, eventId: randomUUID() });
      expect((await readOrder(id)).dispatchStatus).toBe('WAITING_FOR_RIDER');
    }
    return ids;
  }

  it('offers the order to a rider who comes online, without waiting for the retry', async () => {
    const [orderId] = (await waitingOrders(1)) as [string];
    expect((await pending(orderId)).due).toBe(false);
    expect((await postPing(app, actors.riders[0]!, actors.near, 1)).status).toBe(200);
    await waitFor('the retry to be brought forward', async () => (await pending(orderId)).due);
    await handlePending(orderId);
    expect(await offersOf(orderId)).toMatchObject([
      { riderId: actors.riders[0]!.id, status: 'PENDING' },
    ]);
  });

  it('does nothing for the later pings of a rider who is online', async () => {
    const rider = actors.riders[0]!;
    await pingRiders(redis, [rider.id], { lat: actors.near.lat + 1, lng: actors.near.lng });
    const [orderId] = (await waitingOrders(1)) as [string];
    expect((await postPing(app, rider, actors.near, 1_000_000)).status).toBe(200);
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect((await pending(orderId)).due).toBe(false);
  });

  it('gives a free place to an order that was never offered before an older one', async () => {
    const [ignored, fresh] = (await waitingOrders(2)) as [string, string];
    const [rider, other] = actors.riders.map((actor) => actor.id) as [string, string];
    await prisma.rider.update({ where: { userId: rider }, data: { capacity: 1 } });
    await prisma.offer.create({
      data: {
        orderId: ignored,
        riderId: other,
        dispatchRound: 0,
        status: 'EXPIRED',
        expiresAt: new Date(),
        reservationReleasedAt: new Date(),
      },
    });
    await pingRiders(redis, [rider], actors.near);
    expect(await wakeWaitingOrders({ prisma, redis, env }, rider)).toBe(1);
    expect((await pending(fresh)).due).toBe(true);
    expect((await pending(ignored)).due).toBe(false);
  });

  it('wakes the longest-waiting orders, one per free place, and only once', async () => {
    const [first, second] = (await waitingOrders(2)) as [string, string];
    const rider = actors.riders[0]!.id;
    await prisma.rider.update({ where: { userId: rider }, data: { capacity: 1 } });
    await pingRiders(redis, [rider], actors.near);
    const woken = await Promise.all(
      Array.from({ length: 5 }, () => wakeWaitingOrders({ prisma, redis, env }, rider)),
    );
    expect(woken.reduce((sum, count) => sum + count, 0)).toBeGreaterThanOrEqual(1);
    expect((await pending(first)).due).toBe(true);
    await handlePending(first);
    expect(await wakeWaitingOrders({ prisma, redis, env }, rider)).toBe(0);
    await pending(second);
    await expectLoadsIntact(prisma);
  });

  it('wakes a different order for each of many riders who become free together', async () => {
    const crowd = await seedActors(app, { riders: 8, capacity: 1 });
    actors = crowd;
    const orderIds = await waitingOrders(8);
    const riders = crowd.riders.map((rider) => rider.id);
    await pingRiders(redis, riders, crowd.near);
    await Promise.all(riders.map((rider) => wakeWaitingOrders({ prisma, redis, env }, rider)));
    for (const orderId of orderIds) {
      expect((await pending(orderId)).due).toBe(true);
    }
  });

  it('wakes nothing for a rider whose account is inactive', async () => {
    const [orderId] = (await waitingOrders(1)) as [string];
    const rider = actors.riders[0]!.id;
    await pingRiders(redis, [rider], actors.near);
    await prisma.rider.update({ where: { userId: rider }, data: { isActive: false } });
    expect(await wakeWaitingOrders({ prisma, redis, env }, rider)).toBe(0);
    expect((await pending(orderId)).due).toBe(false);
  });

  it('does not use up retries when riders come online and decline', async () => {
    const [orderId] = (await waitingOrders(1)) as [string];
    const { dispatchAttemptCount } = await readOrder(orderId);
    for (const [index, rider] of actors.riders.entries()) {
      expect((await postPing(app, rider, actors.near, 1)).status).toBe(200);
      await waitFor('the retry to be brought forward', async () => (await pending(orderId)).due);
      await handlePending(orderId);
      const offer = (await offersOf(orderId)).find((row) => row.status === 'PENDING');
      expect(offer!.riderId).toBe(rider.id);
      expect((await postOffer(app, rider, offer!.id, 'reject')).status).toBe(200);
      await handlePending(orderId);
      expect(await offersOf(orderId)).toHaveLength(index + 1);
      expect(await readOrder(orderId)).toMatchObject({
        dispatchStatus: 'WAITING_FOR_RIDER',
        dispatchAttemptCount,
      });
    }
  });

  it('keeps the planned retry and the count when the early search finds nobody', async () => {
    const [orderId] = (await waitingOrders(1)) as [string];
    const rider = actors.riders[0]!.id;
    const before = { order: await readOrder(orderId), retry: await pending(orderId) };
    await pingRiders(redis, [rider], actors.near);
    expect(await wakeWaitingOrders({ prisma, redis, env }, rider)).toBe(1);
    await pretendLastSeen(redis, [rider], env.RIDER_OFFLINE_SECONDS + 5);
    await handlePending(orderId);
    const after = { order: await readOrder(orderId), retry: await pending(orderId) };
    expect(after.order.dispatchAttemptCount).toBe(before.order.dispatchAttemptCount);
    expect(after.order.nextDispatchAt).toEqual(before.order.nextDispatchAt);
    expect(after.retry).toMatchObject({ retryAt: before.retry.retryAt, due: false });
    expect(after.retry.early).toBeUndefined();
  });

  it('ignores riders who are far away or silent, and exhausted orders', async () => {
    const [orderId] = (await waitingOrders(1)) as [string];
    const [rider, silent] = actors.riders.map((actor) => actor.id) as [string, string];
    const far = { lat: actors.near.lat + (env.DISPATCH_RADIUS_KM + 1) / 111, lng: actors.near.lng };
    await pingRiders(redis, [rider], far);
    await pingRiders(redis, [silent], actors.near);
    await pretendLastSeen(redis, [silent], env.RIDER_OFFLINE_SECONDS + 5);
    expect(await wakeWaitingOrders({ prisma, redis, env }, rider)).toBe(0);
    expect(await wakeWaitingOrders({ prisma, redis, env }, silent)).toBe(0);
    await prisma.order.update({ where: { id: orderId }, data: { dispatchStatus: 'EXHAUSTED' } });
    await pingRiders(redis, [silent], actors.near);
    expect(await wakeWaitingOrders({ prisma, redis, env }, silent)).toBe(0);
  });

  it.each(['DELIVERED', 'CANCELLED', 'rejected'])('wakes the next order after %s', async (how) => {
    const rider = actors.riders[0]!;
    await prisma.rider.update({ where: { userId: rider.id }, data: { capacity: 1 } });
    await pingRiders(redis, [rider.id], actors.near);
    const [current] = (await insertReadyOrders(prisma, actors, 1)) as [string];
    await handleDispatchRequested({ prisma, redis, env, orderId: current, eventId: randomUUID() });
    const [offer] = await offersOf(current);
    const [next] = (await waitingOrders(1)) as [string];

    if (how === 'rejected') {
      expect((await postOffer(app, rider, offer!.id, 'reject')).status).toBe(200);
    } else {
      expect((await postOffer(app, rider, offer!.id, 'accept')).status).toBe(200);
      if (how === 'DELIVERED') {
        expect((await postStatus(app, rider, current, 'PICKED_UP')).status).toBe(200);
        expect((await postStatus(app, rider, current, 'DELIVERED')).status).toBe(200);
      } else {
        const restaurant = actors.restaurants[0]!;
        const cancelled = await postStatus(app, restaurant, current, 'CANCELLED', 'No more food');
        expect(cancelled.status).toBe(200);
      }
    }
    await waitFor('the retry to be brought forward', async () => (await pending(next)).due);
    await handlePending(next);
    expect(await offersOf(next)).toMatchObject([{ riderId: rider.id, status: 'PENDING' }]);
    await expectLoadsIntact(prisma);
  });
});
