import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { cleanupRiderLocations } from '../src/infrastructure/redis/location-cleanup.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { reconcileRiderCapacity } from '../src/modules/dispatch/capacity.service.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { startMaintenance } from '../src/workers/maintenance.worker.js';
import {
  captureLogs,
  expectLoadsIntact,
  insertOfferedOrders,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { postOffer, seedActors, waitFor, type SeededActors } from './helpers/integration.js';

const DAY_SECONDS = 24 * 60 * 60;

/** G2-10: removal of old rider locations and repair of rider load counters. */
describe('maintenance', () => {
  let fixture: DispatchFixture;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  let riderIds: string[];
  let logs: ReturnType<typeof captureLogs>;

  beforeAll(async () => {
    fixture = await openDispatchFixture(13);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app, { riders: 450, capacity: 3 });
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
    await prisma.rider.updateMany({ data: { activeLoad: 0, capacity: 3 } });
    await redis.flushdb();
    logs = captureLogs();
    return () => {
      logs.restore();
    };
  });

  describe('rider locations', () => {
    const cleanup = () => cleanupRiderLocations(fixture.redis, { offlineSeconds: 60 });

    it('removes offline riders from the index, keeps fresh ones, and can be repeated', async () => {
      const { redis } = fixture;
      const stale = riderIds.slice(0, 430);
      const fresh = riderIds.slice(430);
      await pingRiders(redis, riderIds, actors.near);
      await pretendLastSeen(redis, stale, 61);
      await pretendLastSeen(redis, fresh.slice(0, 10), 55);

      // Two workers at once count every removal only once.
      const results = await Promise.all([cleanup(), cleanup()]);
      expect(results.reduce((sum, result) => sum + result.removedFromGeo, 0)).toBe(stale.length);
      expect((await redis.zrange(RIDER_GEO_KEY, 0, -1)).sort()).toEqual([...fresh].sort());
      expect(await cleanup()).toEqual({ removedFromGeo: 0, forgotten: 0 });

      // Their sequence stays, so a delayed ping cannot bring an old position back.
      expect(await redis.zcard(RIDER_LAST_SEEN_KEY)).toBe(riderIds.length);
      expect(await redis.exists(riderLocationKey(stale[0]!))).toBe(1);
      await pingRiders(redis, [stale[0]!], actors.near);
      expect(await redis.zscore(RIDER_GEO_KEY, stale[0]!)).not.toBeNull();
    });

    it('forgets a rider only after a day without a ping', async () => {
      const { redis } = fixture;
      const [gone, quiet] = riderIds as [string, string];
      await pingRiders(redis, [gone, quiet], actors.near);
      await pretendLastSeen(redis, [gone], DAY_SECONDS + 5);
      await pretendLastSeen(redis, [quiet], DAY_SECONDS - 60);
      expect(await cleanup()).toEqual({ removedFromGeo: 2, forgotten: 1 });
      expect(await redis.exists(riderLocationKey(gone), riderLocationKey(quiet))).toBe(1);
      expect(await redis.zrange(RIDER_LAST_SEEN_KEY, 0, -1)).toEqual([quiet]);
    });
  });

  describe('rider load', () => {
    const load = async (riderId: string) =>
      (await fixture.prisma.rider.findUniqueOrThrow({ where: { userId: riderId } })).activeLoad;
    const setLoad = (riderId: string, activeLoad: number) =>
      fixture.prisma.rider.update({ where: { userId: riderId }, data: { activeLoad } });

    it('repairs counters that are too high or too low and leaves correct ones alone', async () => {
      const [high, low, right, empty] = riderIds as [string, string, string, string];
      await insertOfferedOrders(fixture.prisma, actors, [high, low, low, right], {
        status: 'ACCEPTED',
      });
      await setLoad(high, 3);
      await setLoad(low, 0);
      await setLoad(empty, 2);
      const before = await fixture.prisma.offer.findMany({ orderBy: { id: 'asc' } });

      expect(await reconcileRiderCapacity(fixture.prisma)).toEqual({ mismatched: 3, repaired: 3 });
      expect(await Promise.all([high, low, right, empty].map(load))).toEqual([1, 2, 1, 0]);
      expect(await fixture.prisma.offer.findMany({ orderBy: { id: 'asc' } })).toEqual(before);
      expect(
        logs.records
          .filter((record) => record.msg.includes('did not match'))
          .map((r) => r.rider_id),
      ).toEqual([high, low, empty].sort());
      expect(await reconcileRiderCapacity(fixture.prisma)).toEqual({ mismatched: 0, repaired: 0 });
    });

    it('only reports a rider who holds more offers than capacity', async () => {
      const rider = riderIds[0]!;
      await insertOfferedOrders(fixture.prisma, actors, [rider, rider], { status: 'ACCEPTED' });
      await fixture.prisma.rider.update({
        where: { userId: rider },
        data: { activeLoad: 1, capacity: 1 },
      });
      expect(await reconcileRiderCapacity(fixture.prisma)).toEqual({ mismatched: 1, repaired: 0 });
      expect(await load(rider)).toBe(1);
      expect(await fixture.prisma.offer.count({ where: { status: 'ACCEPTED' } })).toBe(2);
      expect(logs.records).toContainEqual(
        expect.objectContaining({
          level: 50,
          rider_id: rider,
          held_reservations: 2,
          msg: 'Rider holds more offers than capacity; not repaired',
        }),
      );
    });

    it('stays correct while riders are reserved and released at the same time', async () => {
      const riders = actors.riders.slice(0, 5);
      const ids = riders.map((rider) => rider.id);
      await pingRiders(fixture.redis, ids, actors.near);
      const tokens = new Map(riders.map((rider) => [rider.id, rider]));
      let busy = true;
      const reconciling = (async () => {
        while (busy) {
          await setLoad(ids[4]!, 3).catch(() => undefined);
          await reconcileRiderCapacity(fixture.prisma);
        }
      })();
      for (let round = 0; round < 8; round += 1) {
        const orders = await insertReadyOrders(fixture.prisma, actors, 6);
        await Promise.all(
          orders.map((orderId) =>
            handleDispatchRequested({
              prisma: fixture.prisma,
              redis: fixture.redis,
              env: fixture.env,
              orderId,
            }),
          ),
        );
        const offers = await fixture.prisma.offer.findMany({ where: { status: 'PENDING' } });
        const answers = await Promise.all(
          offers.map((offer) => postOffer(app, tokens.get(offer.riderId)!, offer.id, 'reject')),
        );
        expect(answers.filter((answer) => answer.status !== 200)).toEqual([]);
      }
      busy = false;
      await reconciling;
      await reconcileRiderCapacity(fixture.prisma);
      await expectLoadsIntact(fixture.prisma);
    }, 40_000);
  });

  it('runs both tasks when the worker starts', async () => {
    const { prisma, redis, env } = fixture;
    const rider = riderIds[0]!;
    await pingRiders(redis, [rider], actors.near);
    await pretendLastSeen(redis, [rider], 120);
    await prisma.rider.update({ where: { userId: rider }, data: { activeLoad: 2 } });
    const maintenance = startMaintenance({ prisma, redis, env });
    try {
      await waitFor('both repairs', async () => {
        const row = await prisma.rider.findUniqueOrThrow({ where: { userId: rider } });
        return row.activeLoad === 0 && (await redis.zcard(RIDER_GEO_KEY)) === 0;
      });
    } finally {
      await maintenance.stop();
    }
  });
});
