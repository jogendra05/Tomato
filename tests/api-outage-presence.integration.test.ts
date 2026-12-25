import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { createApiHeartbeat } from '../src/infrastructure/redis/api-heartbeat.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import {
  startOfferExpiryLoop,
  type OfferExpiryHandle,
} from '../src/workers/offer-expiry.worker.js';
import {
  expectLoadsIntact,
  holdOrderLock,
  insertOfferedOrders,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  pretendObservedFor,
  sleep,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { seedActors, waitFor, type SeededActors } from './helpers/integration.js';

/** Must be longer than the 5 seconds after which the worker notices that no API reports. */
const WINDOW_SECONDS = 7;

/** G3-13 and G3-27: silence proves a rider offline only while pings could arrive. */
describe('rider presence around an API outage', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let actors: SeededActors;
  let riderIds: string[];
  let loop: OfferExpiryHandle | undefined;
  const cleanups: Array<() => Promise<void> | void> = [];

  beforeAll(async () => {
    fixture = await openDispatchFixture(1);
    ({ prisma, redis } = fixture);
    env = { ...fixture.env, RIDER_OFFLINE_SECONDS: WINDOW_SECONDS, OFFER_EXPIRY_POLL_MS: 200 };
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    await prisma.offer.deleteMany();
    actors = await seedActors(createApp({ env, prisma, redis }), { riders: 4 });
    riderIds = actors.riders.map((rider) => rider.id);
    return async () => {
      await loop?.stop();
      loop = undefined;
      for (const cleanup of cleanups.splice(0)) {
        await cleanup();
      }
    };
  });

  const assignedRiders = async (): Promise<string[]> =>
    (
      await prisma.order.findMany({
        where: { assignedRiderId: { in: riderIds } },
        select: { assignedRiderId: true },
      })
    ).map((order) => order.assignedRiderId!);

  /** An API process as Redis sees it: its heartbeat, and the pings of the riders it serves. */
  function startApiProcess(serves: () => string[]): { stop: () => Promise<void> } {
    const heartbeat = createApiHeartbeat(redis);
    heartbeat.start();
    const ping = (): void => {
      void pingRiders(redis, serves(), actors.near);
    };
    ping();
    const pinger = setInterval(ping, 500);
    let stopped = false;
    const stop = async (): Promise<void> => {
      if (!stopped) {
        stopped = true;
        clearInterval(pinger);
        await heartbeat.stop();
      }
    };
    cleanups.push(stop);
    return { stop };
  }

  it('keeps every assignment through the outage and clears only a rider who stays silent', async () => {
    await insertOfferedOrders(prisma, actors, riderIds, { status: 'ACCEPTED' });
    const [silent, ...reporting] = riderIds;
    const before = startApiProcess(() => riderIds);
    await pretendObservedFor(redis, 600);
    loop = startOfferExpiryLoop({ prisma, redis, env });
    await sleep(1000);
    expect(await assignedRiders()).toHaveLength(4);

    await before.stop();
    await sleep(WINDOW_SECONDS * 1000 + 3000);
    expect(await assignedRiders()).toHaveLength(4);

    const backAt = Date.now();
    startApiProcess(() => reporting);
    await waitFor('the silent rider', async () => !(await assignedRiders()).includes(silent!));
    expect(Date.now() - backAt).toBeGreaterThan(WINDOW_SECONDS * 1000 - 300);
    await sleep(1000);
    expect((await assignedRiders()).sort()).toEqual([...reporting].sort());
    await expectLoadsIntact(prisma);
  }, 40_000);

  it('still clears a silent rider while one of two API processes is down', async () => {
    await insertOfferedOrders(prisma, actors, riderIds, { status: 'ACCEPTED' });
    const [silent, ...reporting] = riderIds;
    const first = startApiProcess(() => [silent!]);
    startApiProcess(() => reporting);
    await pretendObservedFor(redis, 600);
    loop = startOfferExpiryLoop({ prisma, redis, env });
    await sleep(1000);
    await first.stop();
    const stoppedAt = Date.now();
    await waitFor('the silent rider', async () => !(await assignedRiders()).includes(silent!));
    expect(Date.now() - stoppedAt).toBeGreaterThan(WINDOW_SECONDS * 1000 - 1000);
    expect((await assignedRiders()).sort()).toEqual([...reporting].sort());
  }, 30_000);

  it('spares a rider who reports while the pass is still clearing others', async () => {
    const rows = await insertOfferedOrders(prisma, actors, riderIds, { status: 'ACCEPTED' });
    await pretendObservedFor(redis, 600);
    await pretendLastSeen(redis, riderIds, 120);
    // The pass works in the order of the offer IDs, two at a time.
    const ordered = [...rows].sort((a, b) => (a.offerId < b.offerId ? -1 : 1));
    const locks = await Promise.all(
      ordered.slice(0, 2).map((row) => holdOrderLock(prisma, row.orderId)),
    );
    const pass = expireDueOffers({ prisma, redis, env });
    await sleep(500);
    await pingRiders(redis, [ordered[3]!.riderId], actors.near);
    await Promise.all(locks.map((lock) => lock.release()));
    await pass;
    expect(await assignedRiders()).toEqual([ordered[3]!.riderId]);
    await expectLoadsIntact(prisma);
  }, 20_000);
});
