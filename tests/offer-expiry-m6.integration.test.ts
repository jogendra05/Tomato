import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { createApiHeartbeat } from '../src/infrastructure/redis/api-heartbeat.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { executeSupportTool } from '../src/modules/support/tools.js';
import { startOfferExpiryLoop } from '../src/workers/offer-expiry.worker.js';
import {
  expectLoadsIntact,
  holdOrderLock,
  insertOfferedOrders,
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
  seedActors,
  waitFor,
  type SeededActors,
} from './helpers/integration.js';

const WINDOW_SECONDS = 4;

/** G2-04 (also R-01), G2-09, G2-13 and G2-16: when an offer or an accepted assignment may end. */
describe('offer expiry and offline riders', () => {
  let fixture: DispatchFixture;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  let riderIds: string[];

  beforeAll(async () => {
    fixture = await openDispatchFixture(5);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app, { riders: 130, capacity: 2 });
    riderIds = actors.riders.map((rider) => rider.id);
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    const { prisma, redis } = fixture;
    await prisma.offer.deleteMany();
    await prisma.orderEvent.deleteMany();
    await prisma.outboxEvent.deleteMany();
    await prisma.order.deleteMany();
    await prisma.rider.updateMany({ data: { activeLoad: 0 } });
    await redis.flushdb();
  });

  const accepted = async (): Promise<Set<string>> =>
    new Set(
      (
        await fixture.prisma.order.findMany({
          where: { assignedRiderId: { not: null } },
          select: { assignedRiderId: true },
        })
      ).map((order) => order.assignedRiderId!),
    );

  /** Runs the worker's loop with a short offline window while `pinging` riders report in. */
  async function withLoop(
    redisUrl: string,
    pinging: string[],
    run: (network: { online: boolean }) => Promise<void>,
  ): Promise<void> {
    const network = { online: true };
    const redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, enableOfflineQueue: false });
    redis.on('error', () => undefined);
    const ping = (): void => {
      if (network.online) {
        void pingRiders(fixture.redis, pinging, actors.near);
      }
    };
    ping();
    const pinger = setInterval(ping, 1000);
    // The API process stays up in these tests; only its network or Redis fails.
    const heartbeat = createApiHeartbeat(fixture.redis);
    heartbeat.start();
    const loop = startOfferExpiryLoop({
      prisma: fixture.prisma,
      redis,
      env: { ...fixture.env, RIDER_OFFLINE_SECONDS: WINDOW_SECONDS, OFFER_EXPIRY_POLL_MS: 200 },
    });
    try {
      await run(network);
    } finally {
      clearInterval(pinger);
      await heartbeat.stop();
      await loop.stop();
      redis.disconnect();
    }
  }

  it('keeps every assignment when Redis loses its data, and still clears a silent rider later', async () => {
    const pinging = riderIds.slice(0, 20);
    const silent = riderIds[20]!;
    await insertOfferedOrders(fixture.prisma, actors, [...pinging, silent], { status: 'ACCEPTED' });
    await pingRiders(fixture.redis, [silent], actors.near);

    await withLoop(fixture.redisUrl, pinging, async () => {
      await sleep(3000);
      expect((await accepted()).size).toBe(21);
      await fixture.redis.flushdb();
      const lostAt = Date.now();
      await sleep(2500);
      expect((await accepted()).size).toBe(21);

      // Nothing was heard from this rider for a full window after the loss.
      await waitFor('the silent rider to be cleared', async () => !(await accepted()).has(silent));
      expect(Date.now() - lostAt).toBeGreaterThan(WINDOW_SECONDS * 1000 - 200);
      expect(Date.now() - lostAt).toBeLessThan(WINDOW_SECONDS * 1000 + 6000);
      await sleep(1000);
      expect(await accepted()).toEqual(new Set(pinging));
    });
    await expectLoadsIntact(fixture.prisma);
  }, 40_000);

  it('keeps every assignment when Redis was unreachable for longer than the window', async () => {
    const pinging = riderIds.slice(0, 10);
    const proxy = await startCuttableProxy(fixture.redisUrl);
    await insertOfferedOrders(fixture.prisma, actors, pinging, { status: 'ACCEPTED' });
    try {
      await withLoop(proxy.url, pinging, async (network) => {
        await sleep(WINDOW_SECONDS * 1000 + 1000);
        network.online = false;
        proxy.cut();
        await sleep(11_500);
        // Redis answers again with its old data before any rider has pinged.
        proxy.restore();
        await sleep(2500);
        expect((await accepted()).size).toBe(10);
        network.online = true;
        await sleep(WINDOW_SECONDS * 1000 + 1500);
        expect((await accepted()).size).toBe(10);
      });
    } finally {
      await proxy.close();
    }
    await expectLoadsIntact(fixture.prisma);
  }, 60_000);

  it('keeps every assignment when PostgreSQL was down for longer than the window', async () => {
    const { prisma, redis, env } = fixture;
    const riders = actors.riders.slice(0, 10);
    const silent = riders[9]!;
    const proxy = await startCuttableProxy(fixture.databaseUrl);
    const flaky = new PrismaClient({ datasources: { db: { url: proxy.url } }, log: [] });
    const flakyApp = createApp({ env, prisma: flaky, redis });
    await insertOfferedOrders(
      prisma,
      actors,
      riders.map((rider) => rider.id),
      { status: 'ACCEPTED' },
    );
    let pinging = riders;
    let sequence = 1_000_000;
    const answers: number[] = [];
    const ping = async (): Promise<void> => {
      sequence += 1;
      const responses = await Promise.all(
        pinging.map((rider) => postPing(flakyApp, rider, actors.near, sequence)),
      );
      answers.push(...responses.map((response) => response.status));
    };
    await ping();
    await pretendObservedFor(redis, 300);
    const pinger = setInterval(() => void ping(), 800);
    const heartbeat = createApiHeartbeat(redis);
    heartbeat.start();
    const loop = startOfferExpiryLoop({
      prisma: flaky,
      redis,
      env: { ...env, RIDER_OFFLINE_SECONDS: WINDOW_SECONDS, OFFER_EXPIRY_POLL_MS: 200 },
    });
    try {
      await sleep(500);
      proxy.cut();
      answers.length = 0;
      await sleep(WINDOW_SECONDS * 1000 + 2500);
      expect(new Set(answers)).toEqual(new Set([503]));

      // The worker looks at the riders before any of them gets another ping through.
      pinging = [];
      await sleep(200);
      proxy.restore();
      await sleep(2000);
      expect((await accepted()).size).toBe(10);
      await expectLoadsIntact(prisma);

      pinging = riders.filter((rider) => rider !== silent);
      await waitFor(
        'the silent rider to be cleared',
        async () => !(await accepted()).has(silent.id),
      );
      expect(await accepted()).toEqual(new Set(pinging.map((rider) => rider.id)));
      await expectLoadsIntact(prisma);
    } finally {
      clearInterval(pinger);
      await heartbeat.stop();
      await loop.stop();
      await flaky.$disconnect();
      await proxy.close();
    }
  }, 60_000);

  it('expires other offers on time while one offer keeps failing', async () => {
    const { prisma, redis, env } = fixture;
    const overdue = { status: 'PENDING', expiresInMs: -1000 } as const;
    const [failing] = await insertOfferedOrders(prisma, actors, [riderIds[0]!], overdue);
    await prisma.$executeRawUnsafe(`
      CREATE FUNCTION fail_one_offer() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.id = '${failing!.offerId}' THEN RAISE EXCEPTION 'simulated failure'; END IF;
        RETURN NEW;
      END $$`);
    await prisma.$executeRawUnsafe(
      'CREATE TRIGGER fail_one BEFORE UPDATE ON offers FOR EACH ROW EXECUTE FUNCTION fail_one_offer()',
    );
    const loop = startOfferExpiryLoop({
      prisma,
      redis,
      env: { ...env, OFFER_EXPIRY_POLL_MS: 200 },
    });
    try {
      // Failures after about 0, 1 and 3 seconds; the next try is due after 7.
      await sleep(3700);
      const healthy = await insertOfferedOrders(prisma, actors, riderIds.slice(1, 6), overdue);
      loop.wake();
      await waitFor(
        'the healthy offers to expire',
        async () =>
          (await prisma.offer.count({
            where: { id: { in: healthy.map((row) => row.offerId) }, status: 'EXPIRED' },
          })) === healthy.length,
        2000,
      );
      const stuck = await prisma.offer.findUniqueOrThrow({ where: { id: failing!.offerId } });
      expect(stuck.status).toBe('PENDING');
    } finally {
      await loop.stop();
      await prisma.$executeRawUnsafe('DROP FUNCTION fail_one_offer() CASCADE');
    }
    await expectLoadsIntact(prisma);
  }, 30_000);

  it('checks all 260 assignments and clears each offline rider although one offer fails', async () => {
    const { prisma, redis, env } = fixture;
    const rows = await insertOfferedOrders(prisma, actors, [...riderIds, ...riderIds], {
      status: 'ACCEPTED',
    });
    await pingRiders(redis, riderIds, actors.near);
    await pretendObservedFor(redis, 300);
    const offline = riderIds.filter((_, index) => index % 13 === 0);
    await pretendLastSeen(redis, offline, 90);
    const affected = rows.filter((row) => offline.includes(row.riderId));
    const failing = affected[3]!;
    await prisma.$executeRawUnsafe(`
      CREATE FUNCTION fail_one_offer() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.id = '${failing.offerId}' THEN RAISE EXCEPTION 'simulated failure'; END IF;
        RETURN NEW;
      END $$`);
    await prisma.$executeRawUnsafe(
      'CREATE TRIGGER fail_one BEFORE UPDATE ON offers FOR EACH ROW EXECUTE FUNCTION fail_one_offer()',
    );
    try {
      const result = await expireDueOffers({ prisma, redis, env });
      expect(result).toMatchObject({ cleared: affected.length - 1, failed: 1 });
      const left = await prisma.order.findMany({ where: { assignedRiderId: { in: offline } } });
      expect(left.map((order) => order.id)).toEqual([failing.orderId]);
      expect(await prisma.order.count({ where: { assignedRiderId: { not: null } } })).toBe(
        rows.length - affected.length + 1,
      );
      await expectLoadsIntact(prisma);
    } finally {
      await prisma.$executeRawUnsafe('DROP FUNCTION fail_one_offer() CASCADE');
    }
    expect(await expireDueOffers({ prisma, redis, env })).toMatchObject({ cleared: 1, failed: 0 });
    await expectLoadsIntact(prisma);
  }, 40_000);

  it('does not judge riders offline while Redis is unreachable, but still expires offers', async () => {
    const { prisma, env } = fixture;
    const [kept] = await insertOfferedOrders(prisma, actors, [riderIds[0]!], {
      status: 'ACCEPTED',
    });
    const [overdue] = await insertOfferedOrders(prisma, actors, [riderIds[1]!], {
      status: 'PENDING',
      expiresInMs: -1000,
    });
    const down = new Redis('redis://127.0.0.1:1', { lazyConnect: true, retryStrategy: () => null });
    down.on('error', () => undefined);
    expect(await expireDueOffers({ prisma, redis: down, env })).toMatchObject({ cleared: 1 });
    const statuses = await prisma.offer.findMany({ select: { id: true, status: true } });
    expect(new Map(statuses.map((offer) => [offer.id, offer.status]))).toEqual(
      new Map([
        [kept!.offerId, 'ACCEPTED'],
        [overdue!.offerId, 'EXPIRED'],
      ]),
    );
    await expectLoadsIntact(prisma);
  });

  it.each([
    ['PENDING', -1000, 0, 'dispatch.offer_expired', 'OFFER_TIMEOUT', 'EXPIRED'],
    ['PENDING', 60_000, 90, 'dispatch.offer_expired', 'RIDER_OFFLINE', 'EXPIRED'],
    ['ACCEPTED', 60_000, 90, 'dispatch.assignment_cleared', 'RIDER_OFFLINE', 'CANCELLED'],
  ] as const)(
    'records why a %s offer ended (expiry %i ms, silent %i s)',
    async (status, expiresInMs, silentFor, eventType, reason, finalStatus) => {
      const { prisma, redis, env } = fixture;
      const riderId = riderIds[0]!;
      const [row] = await insertOfferedOrders(prisma, actors, [riderId], { status, expiresInMs });
      await pingRiders(redis, [riderId], actors.near);
      await pretendObservedFor(redis, 300);
      await pretendLastSeen(redis, [riderId], silentFor);
      await expireDueOffers({ prisma, redis, env });
      await expireDueOffers({ prisma, redis, env });

      const events = await prisma.orderEvent.findMany({ where: { orderId: row!.orderId } });
      expect(events).toHaveLength(1);
      expect(events[0]).toMatchObject({
        eventType,
        payload: { offer_id: row!.offerId, rider_id: riderId, reason },
      });
      expect((await prisma.offer.findUniqueOrThrow({ where: { id: row!.offerId } })).status).toBe(
        finalStatus,
      );
      const timeline = await executeSupportTool('get_order_timeline', {
        prisma,
        redis: fixture.redis,
        env: fixture.env,
        actor: { userId: actors.customers[0]!.id, role: 'CUSTOMER' },
        orderId: row!.orderId,
      });
      expect(timeline).toEqual([expect.objectContaining({ event_type: eventType })]);
      const outbox = await prisma.outboxEvent.findMany({ select: { eventType: true } });
      expect(outbox.map((event) => event.eventType).sort()).toEqual(
        [eventType, 'dispatch.requested'].sort(),
      );
      await expectLoadsIntact(prisma);
    },
  );

  describe('an answer held up by a lock', () => {
    async function answerDuringLock(action: 'accept' | 'reject', expiresInMs: number) {
      const rider = actors.riders[0]!;
      const [row] = await insertOfferedOrders(fixture.prisma, actors, [rider.id], {
        status: 'PENDING',
      });
      const lock = await holdOrderLock(fixture.prisma, row!.orderId);
      await fixture.prisma.offer.update({
        where: { id: row!.offerId },
        data: { expiresAt: new Date(Date.now() + expiresInMs) },
      });
      const answer = postOffer(app, rider, row!.offerId, action).then((response) => response);
      await sleep(1500);
      await lock.release();
      const response = await answer;
      const offer = await fixture.prisma.offer.findUniqueOrThrow({ where: { id: row!.offerId } });
      await expectLoadsIntact(fixture.prisma);
      return { response, offer };
    }

    it.each(['accept', 'reject'] as const)(
      'refuses to %s once the offer expired',
      async (action) => {
        const { response, offer } = await answerDuringLock(action, 700);
        expect(response.status).toBe(409);
        expect(response.body.error.code).toBe('OFFER_NOT_AVAILABLE');
        expect(offer).toMatchObject({ status: 'PENDING', reservationReleasedAt: null });
      },
    );

    it.each([
      ['accept', 'ACCEPTED'],
      ['reject', 'REJECTED'],
    ] as const)('lets the rider %s when the offer is still open', async (action, status) => {
      const { response, offer } = await answerDuringLock(action, 30_000);
      expect(response.status).toBe(200);
      expect(offer.status).toBe(status);
    });
  });
});
