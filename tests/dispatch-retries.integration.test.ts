import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { RIDER_OBSERVATION_KEY } from '../src/infrastructure/redis/location-keys.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import {
  listOrdersNeedingAttention,
  redriveOrder,
  type OrderRedriveResult,
} from '../src/modules/orders/redrive.service.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import {
  captureLogs,
  expectLoadsIntact,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  pretendObservedFor,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { postOffer, postStatus, seedActors, type SeededActors } from './helpers/integration.js';

const RETRY_SECONDS = 5;
/** Fewer than the default, so that the tests reach the end. */
const MAX_RETRIES = 5;
const STRANDED_AFTER_SECONDS = 240;

/** How long dispatch tries by itself, and how operators take over. */
describe('dispatch retries', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  let orderId: string;

  beforeAll(async () => {
    fixture = await openDispatchFixture(9, { DISPATCH_MAX_RETRIES: String(MAX_RETRIES) });
    ({ prisma, redis, env } = fixture);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    actors = await seedActors(app, { riders: 2 });
    [orderId] = (await insertReadyOrders(prisma, actors, 1)) as [string];
  });

  const dispatch = (eventId: string = randomUUID(), on = prisma): Promise<void> =>
    handleDispatchRequested({ prisma: on, redis, env, orderId, eventId });
  const readOrder = () => prisma.order.findUniqueOrThrow({ where: { id: orderId } });
  const unsentRequests = () =>
    prisma.outboxEvent.findMany({
      where: { aggregateId: orderId, eventType: 'dispatch.requested', publishedAt: null },
    });
  const redrive = (dryRun = false): Promise<OrderRedriveResult> =>
    redriveOrder(prisma, {
      orderId,
      acceptTimeoutSeconds: 300,
      strandedAfterSeconds: STRANDED_AFTER_SECONDS,
      dryRun,
    });
  const attention = async () =>
    (
      await listOrdersNeedingAttention(prisma, {
        limit: 1000,
        strandedAfterSeconds: STRANDED_AFTER_SECONDS,
      })
    ).filter((order) => order.order_id === orderId);

  /** Takes the pending retry out of the outbox, as the relay would. */
  async function takeRetry(): Promise<{ eventId: string; delaySeconds: number }> {
    const [event, ...others] = await unsentRequests();
    expect(others).toEqual([]);
    await prisma.outboxEvent.update({
      where: { id: event!.id },
      data: { publishedAt: new Date() },
    });
    return {
      eventId: event!.id,
      delaySeconds: (event!.availableAt.getTime() - event!.createdAt.getTime()) / 1000,
    };
  }

  async function exhaust(): Promise<number[]> {
    const delays: number[] = [];
    let eventId: string = randomUUID();
    for (let retry = 0; retry < MAX_RETRIES; retry += 1) {
      await dispatch(eventId);
      const next = await takeRetry();
      eventId = next.eventId;
      delays.push(next.delaySeconds);
    }
    await dispatch(eventId);
    return delays;
  }

  it('searches again every five seconds up to the limit, then hands the order to operations', async () => {
    expect(env.DISPATCH_RETRY_SECONDS).toBe(RETRY_SECONDS);
    const logs = captureLogs();
    let delays: number[];
    try {
      delays = await exhaust();
    } finally {
      logs.restore();
    }
    expect(delays).toHaveLength(MAX_RETRIES);
    for (const delay of delays) {
      expect(delay).toBeGreaterThan(RETRY_SECONDS - 0.5);
      expect(delay).toBeLessThan(RETRY_SECONDS * 1.2 + 0.5);
    }
    expect(await readOrder()).toMatchObject({
      status: 'READY',
      paymentStatus: 'SUCCEEDED',
      dispatchStatus: 'EXHAUSTED',
      dispatchAttemptCount: MAX_RETRIES,
      nextDispatchAt: null,
      opsAttentionReason: 'DISPATCH_EXHAUSTED',
      refundRequired: false,
    });
    expect(await unsentRequests()).toEqual([]);
    expect(logs.records.filter((record) => record.alert === true)).toMatchObject([
      { level: 50, order_id: orderId, reason: 'DISPATCH_EXHAUSTED' },
    ]);
    expect(await attention()).toMatchObject([{ reason: 'DISPATCH_EXHAUSTED' }]);
    expect(
      await prisma.outboxEvent.count({
        where: { aggregateId: orderId, eventType: 'dispatch.exhausted' },
      }),
    ).toBe(1);

    // Nothing but an operator starts it again, not even a rider next door and a stray event.
    await pingRiders(redis, [actors.riders[0]!.id], actors.near);
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId } })).toBe(0);
    expect(await unsentRequests()).toEqual([]);
  });

  it('continues the count after a restart, because it is stored', async () => {
    await dispatch();
    const { eventId } = await takeRetry();
    const restarted = new PrismaClient({ datasources: { db: { url: fixture.databaseUrl } } });
    try {
      await dispatch(eventId, restarted);
    } finally {
      await restarted.$disconnect();
    }
    expect((await readOrder()).dispatchAttemptCount).toBe(2);
    expect((await takeRetry()).delaySeconds).toBeGreaterThan(RETRY_SECONDS - 0.5);
  });

  it('schedules one retry when the same event arrives many times', async () => {
    const eventId = randomUUID();
    await Promise.all(Array.from({ length: 6 }, () => dispatch(eventId)));
    await dispatch(eventId);
    expect(await unsentRequests()).toHaveLength(1);
    expect((await readOrder()).dispatchAttemptCount).toBe(1);
  });

  it('does not count a Redis outage as a search', async () => {
    const down = new Redis('redis://127.0.0.1:1', {
      maxRetriesPerRequest: 0,
      retryStrategy: () => null,
      lazyConnect: true,
    });
    down.on('error', () => undefined);
    for (let attempt = 0; attempt < 8; attempt += 1) {
      await handleDispatchRequested({ prisma, redis: down, env, orderId, eventId: randomUUID() });
      expect((await takeRetry()).delaySeconds).toBeGreaterThan(9);
    }
    expect(await readOrder()).toMatchObject({
      dispatchStatus: 'WAITING_FOR_RIDER',
      dispatchAttemptCount: 0,
      opsAttentionReason: null,
    });
  });

  it('does not count searches while no API is up, and counts again afterwards', async () => {
    const reportApi = async (secondsAgo: number): Promise<void> => {
      const [seconds] = await redis.time();
      await redis.hset(RIDER_OBSERVATION_KEY, { api: (Number(seconds) - secondsAgo) * 1000 });
    };
    await reportApi(30);
    for (let attempt = 0; attempt < 8; attempt += 1) {
      await dispatch();
      expect((await takeRetry()).delaySeconds).toBeGreaterThan(9);
    }
    expect(await readOrder()).toMatchObject({
      dispatchStatus: 'WAITING_FOR_RIDER',
      dispatchAttemptCount: 0,
      opsAttentionReason: null,
    });

    await reportApi(0);
    await dispatch();
    expect((await readOrder()).dispatchAttemptCount).toBe(1);
  });

  it('gives an exhausted order one new round, however often operators ask', async () => {
    await exhaust();
    expect(await redrive(true)).toBe('DISPATCH_QUEUED');
    expect((await readOrder()).dispatchStatus).toBe('EXHAUSTED');

    const answers = await Promise.all(Array.from({ length: 5 }, () => redrive()));
    expect(answers.sort()).toEqual([
      'DISPATCH_QUEUED',
      ...Array.from({ length: 4 }, () => 'NOTHING_TO_DO'),
    ]);
    expect(await readOrder()).toMatchObject({
      dispatchStatus: 'QUEUED',
      dispatchAttemptCount: 0,
      dispatchRound: 1,
      opsAttentionReason: null,
      opsAttentionAt: null,
    });
    expect(await attention()).toEqual([]);

    // Sent to Kafka but not handled yet: a second event would use up the retries twice as fast.
    const { eventId } = await takeRetry();
    expect(await redrive()).toBe('NOTHING_TO_DO');
    expect(await unsentRequests()).toEqual([]);

    await pingRiders(redis, [actors.riders[0]!.id], actors.near);
    await dispatch(eventId);
    expect(await prisma.offer.count({ where: { orderId, status: 'PENDING' } })).toBe(1);
    expect(await redrive()).toBe('NOTHING_TO_DO');
  });

  it('redrives an exhausted order even if an event of the old round is still waiting', async () => {
    await exhaust();
    await prisma.outboxEvent.create({
      data: { aggregateId: orderId, eventType: 'dispatch.requested', payload: {} },
    });
    expect(await redrive()).toBe('DISPATCH_QUEUED');
  });

  it('lists and redrives a READY order whose dispatch event was lost', async () => {
    expect(await attention()).toEqual([]);
    expect(await redrive()).toBe('NOTHING_TO_DO');
    await prisma.$executeRaw`
      UPDATE orders SET updated_at = NOW() - INTERVAL '5 minutes' WHERE id = ${orderId}::uuid
    `;
    expect(await attention()).toMatchObject([{ reason: 'STRANDED' }]);

    // A delayed retry means that dispatch still works on it; a dead-lettered one does not.
    const event = await prisma.outboxEvent.create({
      data: { aggregateId: orderId, eventType: 'dispatch.requested', payload: {} },
    });
    expect(await attention()).toEqual([]);
    expect(await redrive()).toBe('NOTHING_TO_DO');
    await prisma.outboxEvent.update({
      where: { id: event.id },
      data: { deadLetteredAt: new Date() },
    });
    expect(await attention()).toMatchObject([{ reason: 'STRANDED' }]);
    expect(await redrive()).toBe('DISPATCH_QUEUED');
    expect(await attention()).toEqual([]);
  });

  it('marks an exhausted order for refund when an administrator cancels it', async () => {
    await exhaust();
    const id = randomUUID();
    await prisma.user.create({ data: { id, role: 'ADMIN' } });
    const token = await signAccessToken({ userId: id, role: 'ADMIN' }, env, 60);
    const cancelled = await postStatus(app, { id, token }, orderId, 'CANCELLED', 'No rider');
    expect(cancelled.status).toBe(200);
    expect(cancelled.body).toMatchObject({ status: 'CANCELLED', refund_required: true });
    expect(await readOrder()).toMatchObject({
      paymentStatus: 'SUCCEEDED',
      opsAttentionReason: null,
      dispatchStatus: 'NOT_QUEUED',
    });
    expect(await attention()).toEqual([]);
    expect(await redrive()).toBe('NOTHING_TO_DO');
  });

  it('ends an order that every rider ignores, after ten offers to each', async () => {
    await pingRiders(
      redis,
      actors.riders.map((rider) => rider.id),
      actors.near,
    );
    let steps = 0;
    while ((await readOrder()).dispatchStatus !== 'EXHAUSTED') {
      steps += 1;
      expect(steps).toBeLessThan(40);
      await dispatch();
      // The offer runs out, and so does the rider's cooldown.
      await prisma.$executeRaw`
        UPDATE offers SET expires_at = NOW() - INTERVAL '1 second',
          created_at = created_at - INTERVAL '1 hour'
        WHERE order_id = ${orderId}::uuid
      `;
      await expireDueOffers({ prisma, redis, env });
      await prisma.outboxEvent.updateMany({
        where: { aggregateId: orderId, publishedAt: null },
        data: { publishedAt: new Date() },
      });
    }
    const offers = await prisma.offer.groupBy({
      by: ['riderId'],
      where: { orderId },
      _count: true,
    });
    expect(offers.map((entry) => entry._count)).toEqual([10, 10]);
    await expectLoadsIntact(prisma);

    // A new round allows new offers.
    expect(await redrive()).toBe('DISPATCH_QUEUED');
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId, status: 'PENDING' } })).toBe(1);
  }, 30_000);

  /** Ends the pending offer as expired and moves all offers back in time. */
  async function ignoreOffer(secondsLater: number): Promise<string> {
    const { id, riderId } = await prisma.offer.findFirstOrThrow({
      where: { orderId, status: 'PENDING' },
    });
    await prisma.$executeRaw`
      UPDATE offers SET created_at = created_at - ${secondsLater} * INTERVAL '1 second',
        expires_at = CASE WHEN id = ${id}::uuid THEN NOW() - INTERVAL '1 second' ELSE expires_at END
      WHERE order_id = ${orderId}::uuid
    `;
    await expireDueOffers({ prisma, redis, env });
    await prisma.outboxEvent.updateMany({
      where: { aggregateId: orderId, publishedAt: null },
      data: { publishedAt: new Date() },
    });
    return riderId;
  }

  it('offers the order to the only rider again a minute after an ignored offer', async () => {
    expect(env.DISPATCH_RIDER_COOLDOWN_SECONDS).toBe(60);
    const rider = actors.riders[0]!;
    await pingRiders(redis, [rider.id], actors.near);
    await dispatch();
    expect(await ignoreOffer(50)).toBe(rider.id);
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId } })).toBe(1);
    expect((await takeRetry()).delaySeconds).toBeLessThan(RETRY_SECONDS * 1.2 + 0.5);

    await prisma.$executeRaw`
      UPDATE offers SET created_at = created_at - INTERVAL '11 seconds'
      WHERE order_id = ${orderId}::uuid
    `;
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId, riderId: rider.id } })).toBe(2);

    // The wait grows, so that ignored orders leave places for new ones.
    await ignoreOffer(61);
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId } })).toBe(2);
    await prisma.$executeRaw`
      UPDATE offers SET created_at = created_at - INTERVAL '60 seconds'
      WHERE order_id = ${orderId}::uuid
    `;
    await dispatch();
    expect(await prisma.offer.count({ where: { orderId } })).toBe(3);
    await expectLoadsIntact(prisma);
  });

  it('asks a rider who was not asked yet before a nearer one who ignored the order', async () => {
    const near = actors.riders[0]!;
    const far = actors.riders[1]!;
    await pingRiders(redis, [near.id], actors.near);
    await pingRiders(redis, [far.id], { ...actors.near, lat: actors.near.lat + 0.02 });
    const asked: string[] = [];
    for (let offer = 0; offer < 4; offer += 1) {
      await dispatch();
      // Longer than the cooldown, so only the number of earlier offers decides.
      asked.push(await ignoreOffer(181));
    }
    expect(asked).toEqual([near.id, far.id, near.id, far.id]);
  });

  it('starts the count again after a rider accepted and then dropped out', async () => {
    await dispatch();
    await dispatch((await takeRetry()).eventId);
    const rider = actors.riders[0]!;
    await pingRiders(redis, [rider.id], actors.near);
    await dispatch((await takeRetry()).eventId);
    const offer = await prisma.offer.findFirstOrThrow({ where: { orderId } });
    expect(offer.pickupTravelMinutes).toBeGreaterThanOrEqual(0);
    expect((await readOrder()).dispatchAttemptCount).toBe(2);
    expect((await postOffer(app, rider, offer.id, 'accept')).status).toBe(200);
    expect((await readOrder()).dispatchAttemptCount).toBe(0);

    await pretendObservedFor(redis, 600);
    await pretendLastSeen(redis, [rider.id], 120);
    await expireDueOffers({ prisma, redis, env });
    await dispatch((await takeRetry()).eventId);
    expect((await takeRetry()).delaySeconds).toBeLessThan(6.5);
    expect((await readOrder()).dispatchAttemptCount).toBe(1);
  });
});
