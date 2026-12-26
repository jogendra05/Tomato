import type { PrismaClient } from '@prisma/client';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { findNearbyFreshRiders } from '../src/modules/dispatch/candidates.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { planDispatch } from '../src/modules/dispatch/selection.js';
import { redriveOrder } from '../src/modules/orders/redrive.service.js';
import { haversineDistanceKm } from '../src/modules/tracking/eta.js';
import { REDIS_GEO_MAX_LATITUDE, REDIS_GEO_MIN_LATITUDE } from '../src/shared/geo/coordinates.js';
import {
  move,
  openBatchWorld,
  type BatchWorld,
  type Pair,
  type Position,
} from './helpers/batches.js';
import { holdOrderLock, pretendLastSeen, pretendObservedFor, sleep } from './helpers/dispatch.js';
import { postOffer, postPing, postStatus, uniqueNear, waitFor } from './helpers/integration.js';
import { openStream } from './helpers/streams.js';

/** Batches and zones when riders disappear, deadlines pass and places are unusual. */
describe('dispatch under difficult conditions', () => {
  let world: BatchWorld;
  let prisma: PrismaClient;

  beforeAll(async () => {
    world = await openBatchWorld(14);
    ({ prisma } = world);
  }, 60_000);

  afterAll(async () => {
    await world?.close();
  }, 30_000);

  beforeEach(async () => {
    await world.redis.flushdb();
    // Orders of an earlier test must not be partners, demand or offers to expire.
    await prisma.offer.deleteMany();
    await prisma.orderEvent.deleteMany();
    await prisma.outboxEvent.deleteMany();
    await prisma.order.deleteMany();
    await prisma.rider.updateMany({ data: { activeLoad: 0 } });
    return async () => {
      await world.expectConsistent();
    };
  });

  const answer = async (
    pair: Pair,
    index: 0 | 1,
    action: 'accept' | 'reject' = 'accept',
  ): Promise<number> =>
    (await postOffer(world.api.app, pair.rider, pair.offers[index], action)).status;
  const expire = async (): Promise<void> => {
    const { redis, env } = world;
    expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
  };
  async function goSilent(riderId: string): Promise<void> {
    await pretendObservedFor(world.redis, 120);
    await pretendLastSeen(world.redis, [riderId], 61);
  }
  /** A session waits for a row or transaction lock in this database. */
  const waitForBlockedSession = () =>
    waitFor('a blocked transaction', async () => {
      const rows = await prisma.$queryRaw<unknown[]>`
        SELECT pid FROM pg_stat_activity
        WHERE datname = current_database() AND wait_event_type = 'Lock'`;
      return rows.length > 0;
    });
  const requestsOf = (orderId: string): Promise<number> =>
    prisma.outboxEvent.count({
      where: { aggregateId: orderId, eventType: 'dispatch.requested' },
    });
  async function expectBothReleased(pair: Pair): Promise<void> {
    expect(await world.loadOf(pair.rider.id)).toBe(0);
    for (const id of pair.orders) {
      expect(await world.readOrder(id)).toMatchObject({
        status: 'READY',
        dispatchStatus: 'QUEUED',
        assignedRiderId: null,
      });
      expect(await requestsOf(id)).toBe(1);
    }
    // One transaction wrote both, so nobody can have seen one of them released alone.
    const writers = await prisma.$queryRaw<unknown[]>`
      SELECT DISTINCT xmin::text FROM offers WHERE id = ANY(${[...pair.offers]}::uuid[])`;
    expect(writers).toHaveLength(1);
  }

  describe('riders who go offline', () => {
    it.each(['silent', 'disabled'])(
      'becomes %s between the search and the reservation',
      async (how) => {
        const riders = await world.newRiders(2);
        const near = uniqueNear();
        await world.ping(riders[0]!.id, near);
        await world.ping(riders[1]!.id, move(near, 0, 0.3));
        const orders = await world.insertOrders(world.fittingTrips(near));
        // The search is over when the dispatcher asks for the order lock.
        const lock = await holdOrderLock(prisma, orders[0]!);
        const dispatched = world.dispatch(orders[0]!);
        await waitForBlockedSession();
        if (how === 'silent') {
          await goSilent(riders[0]!.id);
        } else {
          await prisma.rider.update({
            where: { userId: riders[0]!.id },
            data: { isActive: false },
          });
        }
        await lock.release();
        await dispatched;
        if (how === 'silent') {
          expect(await world.loadOf(riders[0]!.id)).toBe(2);
          await expire();
          expect(await world.loadOf(riders[0]!.id)).toBe(0);
          await world.ping(riders[1]!.id, move(near, 0, 0.3));
          expect(await world.deliverRequests()).toBe(2);
        }
        const offers = await prisma.offer.findMany({
          where: { orderId: { in: orders }, status: 'PENDING' },
        });
        expect(offers.map((offer) => offer.riderId)).toEqual([riders[1]!.id, riders[1]!.id]);
        expect(await world.loadOf(riders[0]!.id)).toBe(0);
        expect(await world.loadOf(riders[1]!.id)).toBe(2);
      },
    );

    it('is already silent when accepting', async () => {
      const pair = await world.offerPair(await world.newRiders(1));
      await goSilent(pair.rider.id);
      expect(await answer(pair, 0)).toBe(200);
      await expire();
      expect(await world.statusesOf(pair.offers)).toEqual(['CANCELLED', 'CANCELLED']);
      await expectBothReleased(pair);
      expect(await answer(pair, 1)).toBe(409);
    });

    it.each([true, false])(
      'goes silent between the two answers (second answer before the worker: %s)',
      async (answersFirst) => {
        const pair = await world.offerPair(await world.newRiders(1));
        expect(await answer(pair, 0)).toBe(200);
        await goSilent(pair.rider.id);
        if (answersFirst) {
          expect(await answer(pair, 1)).toBe(200);
        }
        await expire();
        expect(await answer(pair, 1)).toBe(409);
        expect(await world.statusesOf(pair.offers)).toEqual(['CANCELLED', 'CANCELLED']);
        await expectBothReleased(pair);
      },
    );

    it('answers or pings at the moment the worker takes the orders back', async () => {
      const riders = await world.newRiders(24);
      const results = new Set<string>();
      for (const [index, rider] of riders.entries()) {
        const pair = await world.offerPair([rider]);
        expect(await answer(pair, 0)).toBe(200);
        await goSilent(rider.id);
        await Promise.all([
          expire(),
          sleep(index % 12).then(async () => {
            if (index < 12) {
              await answer(pair, 1);
            } else {
              await world.ping(rider.id, pair.near);
            }
          }),
        ]);
        const statuses = (await world.statusesOf(pair.offers)).join();
        expect(['CANCELLED,CANCELLED', 'ACCEPTED,ACCEPTED']).toContain(statuses);
        results.add(statuses);
        if (statuses.startsWith('CANCELLED')) {
          await expectBothReleased(pair);
        } else {
          expect(await world.loadOf(rider.id)).toBe(2);
        }
        expect(await world.lostOrders(pair.orders)).toEqual([]);
        await world.redis.flushdb();
      }
      expect(results).toContain('CANCELLED,CANCELLED');
    }, 30_000);

    it('pings while the worker already waits for the locks, and can work again', async () => {
      const pair = await world.offerPair(await world.newRiders(1));
      expect(await answer(pair, 0)).toBe(200);
      await goSilent(pair.rider.id);
      const lock = await holdOrderLock(prisma, pair.orders[1]);
      const expired = expire();
      await waitForBlockedSession();
      await world.ping(pair.rider.id, pair.near);
      await lock.release();
      await expired;
      await expectBothReleased(pair);
      await world.deliverRequests();
      // The cooldown keeps these two away from the rider, but not new ones.
      const [next] = await world.insertOrders([{ pickup: pair.near, delivery: pair.near }]);
      await world.dispatch(next!);
      expect(await world.loadOf(pair.rider.id)).toBe(1);
      expect(await world.lostOrders(pair.orders)).toEqual([]);
    });
  });

  it.each(['accept', 'pickup'] as const)(
    'either the %s of the second order wins or its deadline, never both',
    async (how) => {
      const rounds = 24;
      const riders = await world.newRiders(rounds);
      const wins: boolean[] = [];
      for (const [index, rider] of riders.entries()) {
        const pair = await world.offerPair([rider]);
        expect(await answer(pair, 0)).toBe(200);
        // From long before to well after the deadline, most of them close to it.
        const lead = (index - rounds / 2) * 3;
        await world.setDeadline(pair, 60);
        let done = false;
        const worker = (async () => {
          while (!done) {
            await expire();
          }
        })();
        await sleep(Math.max(0, 50 + lead));
        const status =
          how === 'accept'
            ? await answer(pair, 1)
            : (await postStatus(world.api.app, rider, pair.orders[1], 'PICKED_UP')).status;
        await sleep(Math.max(0, 40 - lead));
        done = true;
        await worker;
        await expire();
        const won = status === 200;
        wins.push(won);
        if (!won) {
          expect([403, 409]).toContain(status);
        }
        const order = await world.readOrder(pair.orders[1]);
        expect(order).toMatchObject({
          status: won && how === 'pickup' ? 'PICKED_UP' : 'READY',
          assignedRiderId: won ? rider.id : null,
          dispatchStatus: won ? 'ASSIGNED' : 'QUEUED',
        });
        expect(await requestsOf(order.id)).toBe(won ? 0 : 1);
        expect((await world.readOrder(pair.orders[0])).assignedRiderId).toBe(rider.id);
        expect(await world.loadOf(rider.id)).toBe(won ? 2 : 1);
        await world.redis.flushdb();
      }
      expect(wins).toContain(true);
      expect(wins).toContain(false);
    },
    30_000,
  );

  describe('riders kept for their own zone', () => {
    /** A busy zone next to a quiet one. The middles of two neighbouring zones, 2 km apart. */
    function zones(): { busy: Position; quiet: Position } {
      const { lat, lng } = uniqueNear();
      const latStep = 2 / 111.32;
      const row = (Math.floor(lat / latStep) + 0.5) * latStep;
      const lngStep = latStep / Math.cos((row * Math.PI) / 180);
      const column = Math.floor(lng / lngStep) + 0.5;
      return {
        busy: { lat: row, lng: column * lngStep },
        quiet: { lat: row, lng: (column + 1) * lngStep },
      };
    }
    /** Trips without length, which no batch can improve. */
    const ordersAt = (point: Position, count: number): Promise<string[]> =>
      world.insertOrders(Array.from({ length: count }, () => ({ pickup: point, delivery: point })));
    const pendingOf = (orderId: string) =>
      prisma.offer.findFirst({ where: { orderId, status: 'PENDING' } });

    it('holds an order back once per round, however many offers it loses', async () => {
      const { busy, quiet } = zones();
      const riders = await world.newRiders(6, 1);
      for (const rider of riders) {
        await world.ping(rider.id, quiet);
      }
      await ordersAt(quiet, 6);
      const [order] = await ordersAt(busy, 12);
      const seen = new Set<string>();
      let held = 0;
      const search = async (): Promise<void> => {
        await world.dispatch(order!);
        let offer = await pendingOf(order!);
        if (!offer) {
          held += 1;
          expect(await world.readOrder(order!)).toMatchObject({ dispatchAttemptCount: 0 });
          await world.dispatch(order!);
          offer = await pendingOf(order!);
        }
        expect(offer).not.toBeNull();
        seen.add(offer!.riderId);
        const rider = riders.find(({ id }) => id === offer!.riderId)!;
        if (seen.size % 2 === 0) {
          expect((await postOffer(world.api.app, rider, offer!.id, 'reject')).status).toBe(200);
        } else {
          await prisma.offer.update({ where: { id: offer!.id }, data: { expiresAt: new Date() } });
          await expire();
        }
      };
      for (let round = 0; round < 5; round += 1) {
        await search();
      }
      expect(held).toBe(1);
      expect(seen.size).toBe(5);

      await prisma.order.update({ where: { id: order! }, data: { dispatchStatus: 'EXHAUSTED' } });
      const redriven = await redriveOrder(prisma, {
        orderId: order!,
        acceptTimeoutSeconds: 300,
        strandedAfterSeconds: 300,
        dryRun: false,
      });
      expect(redriven).toBe('DISPATCH_QUEUED');
      await search();
      expect(held).toBe(2);
    });

    it('gives a held rider to the own zone, or after five seconds to the waiting order', async () => {
      const { busy, quiet } = zones();
      const [stays, leaves] = await world.newRiders(2, 1);
      await world.ping(stays!.id, quiet);
      await world.ping(leaves!.id, quiet);
      const own = await ordersAt(quiet, 2);
      const [waiting] = await ordersAt(busy, 8);
      const started = Date.now();
      await world.dispatch(waiting!);
      expect(await pendingOf(waiting!)).toBeNull();
      const retryAt = (await world.readOrder(waiting!)).nextDispatchAt!.getTime();
      expect(retryAt).toBeGreaterThanOrEqual(started + 5000);
      expect(retryAt).toBeLessThanOrEqual(Date.now() + 5000);
      // One order of the quiet zone is dispatched. The other one never is.
      await world.dispatch(own[0]!);
      expect(await pendingOf(own[0]!)).not.toBeNull();
      const offer = await waitFor(
        'the delayed search',
        async () => {
          await world.deliverRequests();
          return (await pendingOf(waiting!)) ?? undefined;
        },
        8000,
      );
      expect([stays!.id, leaves!.id]).toContain(offer.riderId);
      expect(await world.loadOf(stays!.id)).toBe(1);
      expect(await world.loadOf(leaves!.id)).toBe(1);
    }, 15_000);
  });

  describe('places on the whole map', () => {
    const centers: Array<[string, Position]> = [
      ['just west of 180 degrees', { lat: -16.8, lng: 179.99 }],
      ['at exactly 180 degrees', { lat: 52, lng: 180 }],
      ['at exactly -180 degrees', { lat: 0, lng: -180 }],
      ['at the northern limit', { lat: REDIS_GEO_MAX_LATITUDE, lng: 25 }],
      ['at the southern limit and 180 degrees', { lat: REDIS_GEO_MIN_LATITUDE, lng: 180 }],
      ['in Mumbai', { lat: 19.07, lng: 72.87 }],
      ['at latitude 60', { lat: 60.17, lng: 24.94 }],
    ];

    /** Evenly spread directions and distances up to 1.3 radii, by spherical geometry. */
    function around(center: Position, radiusKm: number, count: number): Position[] {
      const points: Position[] = [];
      const lat = (center.lat * Math.PI) / 180;
      for (let index = 0; points.length < count; index += 1) {
        const bearing = index * 2.399963;
        const angle = (radiusKm * 1.3 * (((index * 37) % 101) + 0.5)) / 101 / 6371;
        const toLat = Math.asin(
          Math.sin(lat) * Math.cos(angle) + Math.cos(lat) * Math.sin(angle) * Math.cos(bearing),
        );
        const toLng =
          (center.lng * Math.PI) / 180 +
          Math.atan2(
            Math.sin(bearing) * Math.sin(angle) * Math.cos(lat),
            Math.cos(angle) - Math.sin(lat) * Math.sin(toLat),
          );
        const point = {
          lat: (toLat * 180) / Math.PI,
          lng: (((((toLng * 180) / Math.PI + 540) % 360) + 360) % 360) - 180,
        };
        if (point.lat >= REDIS_GEO_MIN_LATITUDE && point.lat <= REDIS_GEO_MAX_LATITUDE) {
          points.push(point);
        }
      }
      return points;
    }

    it.each(centers)(
      'finds the same riders and orders as plain geometry %s',
      async (_name, center) => {
        const riders = await world.newRiders(40);
        const [target] = await world.insertOrders([{ pickup: center, delivery: center }]);
        const others = await world.insertOrders(
          Array.from({ length: 40 }, () => ({ pickup: center, delivery: center })),
        );
        for (const radiusKm of [2, 5, 60, 900]) {
          const points = around(center, radiusKm, 40);
          await world.redis.flushdb();
          await Promise.all(points.map((point, index) => world.ping(riders[index]!.id, point)));
          const restaurants = await prisma.order.findMany({ where: { id: { in: others } } });
          await Promise.all(
            restaurants.map((order, index) =>
              prisma.restaurant.update({
                where: { userId: order.restaurantId },
                data: points[index]!,
              }),
            ),
          );
          // Redis uses a slightly larger earth, so nothing is claimed about the last 0.3 percent.
          const inside = (point: Position, km: number): boolean =>
            haversineDistanceKm(center, point) <= km * 0.997;
          const outside = (point: Position, km: number): boolean =>
            haversineDistanceKm(center, point) > km * 1.003;

          const nearby = await findNearbyFreshRiders({
            redis: world.redis,
            restaurantLat: center.lat,
            restaurantLng: center.lng,
            radiusKm,
            offlineSeconds: 60,
          });
          const found = new Map(nearby.map((rider) => [rider.id, rider]));
          points.forEach((point, index) => {
            const rider = found.get(riders[index]!.id);
            if (inside(point, radiusKm)) {
              expect(rider, `rider at ${JSON.stringify(point)}`).toBeDefined();
              const km = haversineDistanceKm(center, point);
              expect(Math.abs(rider!.distanceKm - km)).toBeLessThan(0.003 * km + 0.01);
              expect(haversineDistanceKm(rider!.position, point)).toBeLessThan(0.01);
            } else if (outside(point, radiusKm)) {
              expect(rider).toBeUndefined();
            }
          });

          // The statement that reads demand and partners, with its result kept.
          let demand: { waiting: Array<Position & { orders: number }>; partners: Position[] } = {
            waiting: [],
            partners: [],
          };
          const spying = {
            $queryRaw: async (sql: TemplateStringsArray, ...values: unknown[]) => {
              const rows = await prisma.$queryRaw<
                Array<{
                  waiting: Array<Position & { orders: number }>;
                  partners: Array<{ pickup_lat: number; pickup_lng: number }>;
                }>
              >(sql, ...values);
              demand = {
                waiting: rows[0]!.waiting,
                partners: rows[0]!.partners.map((row) => ({
                  lat: row.pickup_lat,
                  lng: row.pickup_lng,
                })),
              };
              return rows;
            },
          } as unknown as PrismaClient;
          await planDispatch({
            prisma: spying,
            env: {
              ...world.env,
              DISPATCH_RADIUS_KM: radiusKm,
              DISPATCH_BATCH_MAX_DETOUR_KM: radiusKm,
              // Zones widen the search for demand, but not the one for partners.
              SURGE_ZONE_KM: radiusKm / 10,
            },
            orderId: target!,
            trip: { pickup: center, delivery: center },
            riders: nearby,
            firstSearch: true,
            mayBatch: true,
          });
          const key = (point: Position): string =>
            `${point.lat.toFixed(6)},${point.lng.toFixed(6)}`;
          const waiting = new Set(demand.waiting.map(key));
          const partners = new Set(demand.partners.map(key));
          for (const point of points) {
            if (inside(point, radiusKm)) {
              expect(partners, `partner at ${key(point)}`).toContain(key(point));
            }
            if (inside(point, radiusKm * (1 + Math.SQRT2 / 10))) {
              expect(waiting, `demand at ${key(point)}`).toContain(key(point));
            }
          }
        }
      },
      30_000,
    );

    it('tracking shows a rider at exactly 180 degrees where the rider said', async () => {
      const place = { lat: 52, lng: 180 };
      const [rider] = await world.newRiders(1);
      expect((await postPing(world.api.app, rider!, place)).status).toBe(200);
      const [order] = await world.insertOrders([{ pickup: place, delivery: place }]);
      await world.dispatch(order!);
      const offer = await prisma.offer.findFirstOrThrow({ where: { orderId: order! } });
      expect((await postOffer(world.api.app, rider!, offer.id, 'accept')).status).toBe(200);
      const stream = await openStream(world.api.url, order!, world.customers[0]!.token);
      const snapshot = await stream.waitForEvent(
        'the snapshot',
        ({ event }) => event === 'snapshot',
      );
      stream.leave();
      expect(snapshot.data.rider_location).toMatchObject(place);
    });
  });

  it('serves an order at once although 60 older ones nearby do not fit, and then those', async () => {
    const near = uniqueNear();
    const older = await world.insertOrders(
      Array.from({ length: 60 }, () => ({ pickup: near, delivery: move(near, -3, 0) })),
    );
    const [order, late] = await world.insertOrders(world.fittingTrips(near));
    const [rider] = await world.newRiders(1);
    await world.ping(rider!.id, near);
    await world.dispatch(order!);
    // The fitting partner is number 61 and is not looked at, so the order goes alone.
    const offers = await prisma.offer.findMany();
    expect(offers).toHaveLength(1);
    expect(offers[0]).toMatchObject({ orderId: order!, riderId: rider!.id, batchId: null });

    for (const { id } of await world.newRiders(40)) {
      await world.ping(id, near);
    }
    for (const id of [...older, late!]) {
      await world.dispatch(id);
    }
    const waiting = await prisma.order.count({ where: { offers: { none: {} } } });
    expect(waiting).toBe(0);
  }, 20_000);
});
