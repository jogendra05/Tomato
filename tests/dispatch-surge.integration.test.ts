import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { RIDER_LAST_SEEN_KEY } from '../src/infrastructure/redis/location-keys.js';
import { applyLocationUpdate } from '../src/infrastructure/redis/location-update.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { zoneOf } from '../src/modules/dispatch/surge.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { REDIS_GEO_MAX_LATITUDE, REDIS_GEO_MIN_LATITUDE } from '../src/shared/geo/coordinates.js';
import {
  captureLogs,
  createCountingPrisma,
  expectLoadsIntact,
  openDispatchFixture,
  pretendLastSeen,
  pretendObservedFor,
  readDeadlocks,
  startCuttableProxy,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { postOffer, seedActors, uniqueNear, type SeededActors } from './helpers/integration.js';

const KM_PER_DEGREE = 111.32;
const ZONE_KM = 2;

type Point = { lat: number; lng: number };
type Selection = {
  distance_km: number;
  surge_penalty_km: number;
  score_km: number;
  rider_load: number | null;
  rider_zone: { id: string; waiting_orders: number; free_slots: number; pressure: number };
  order_zone: { id: string; waiting_orders: number; free_slots: number; pressure: number };
  candidates: number;
  held_riders: number;
};

/** Bonus feature B: demand and supply around an order decide between riders at similar distances. */
describe('surge-aware dispatch', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: ReturnType<typeof createApp>;
  let base: Point;

  beforeAll(async () => {
    fixture = await openDispatchFixture(14, { EVAL_RATE_LIMIT_PER_MINUTE: '100000' });
    ({ prisma, redis, env } = fixture);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    base = uniqueNear();
    return async () => {
      await expectLoadsIntact(prisma);
    };
  });

  /**
   * A point `east` kilometres from the middle of the zone that lies `column` zones east of the
   * first one. The tests stay in one row of zones.
   */
  function at(column: number, east = 0): Point {
    const latStep = ZONE_KM / KM_PER_DEGREE;
    const lat = (Math.floor(base.lat / latStep) + 0.5) * latStep;
    const lngStep = latStep / Math.cos((lat * Math.PI) / 180);
    const lng = (Math.floor(base.lng / lngStep) + 0.5 + column + east / ZONE_KM) * lngStep;
    return { lat, lng };
  }

  let sequence = 0;
  async function ping(riderId: string, point: Point, on = redis): Promise<void> {
    sequence += 1;
    await applyLocationUpdate(on, { riderId, ...point, sequence });
  }

  /** Riders with a fresh location at the given points. */
  async function ridersAt(points: Point[], capacity = 1): Promise<string[]> {
    const { riders } = await seedActors(app, { riders: points.length, capacity });
    await Promise.all(riders.map((rider, index) => ping(rider.id, points[index]!)));
    return riders.map((rider) => rider.id);
  }

  /** Paid READY orders of one restaurant at `pickup`. Their trips have no length, so none fit. */
  async function ordersAt(pickup: Point, count: number, on = prisma): Promise<string[]> {
    const actors: SeededActors = await seedActors(app, { riders: 1 });
    const restaurantId = actors.restaurants[0]!.id;
    await on.restaurant.update({ where: { userId: restaurantId }, data: pickup });
    const ids = Array.from({ length: count }, () => randomUUID());
    await on.order.createMany({
      data: ids.map((id) => ({
        id,
        customerId: actors.customers[0]!.id,
        restaurantId,
        status: 'READY' as const,
        paymentStatus: 'SUCCEEDED' as const,
        dispatchStatus: 'QUEUED' as const,
        totalPaise: 100,
        deliveryLine1: 'Test Road',
        deliveryLat: pickup.lat,
        deliveryLng: pickup.lng,
        readyAt: new Date(),
      })),
    });
    return ids;
  }

  const dispatch = (orderId: string, options: Partial<Env> = {}, on = prisma, via = redis) =>
    handleDispatchRequested({
      prisma: on,
      redis: via,
      env: { ...env, ...options },
      orderId,
      eventId: randomUUID(),
    });
  /** The rider with the pending offer for this order, if there is one. */
  const riderOf = async (orderId: string): Promise<string | null> =>
    (await prisma.offer.findFirst({ where: { orderId, status: 'PENDING' } }))?.riderId ?? null;
  async function selectionOf(orderId: string): Promise<Selection> {
    const event = await prisma.orderEvent.findFirstOrThrow({
      where: { orderId, eventType: 'dispatch.offer_created' },
      orderBy: { sequence: 'desc' },
    });
    return (event.payload as unknown as { selection: Selection }).selection;
  }
  const readOrder = (id: string) => prisma.order.findUniqueOrThrow({ where: { id } });

  it('01, 03 keeps a rider in a zone with high demand, and follows the demand', async () => {
    // The order is in zone 0. The nearer rider stands in zone 1, the other one in zone -1.
    const [near, far] = (await ridersAt([at(1, -0.9), at(-1, 0.5)])) as [string, string];
    const [first] = (await ordersAt(at(0), 1)) as [string];
    const waiting = await ordersAt(at(1, 0.5), 10);

    await dispatch(first);
    expect(await riderOf(first)).toBe(far);
    const selection = await selectionOf(first);
    expect(selection).toMatchObject({
      surge_penalty_km: 0,
      rider_load: 0,
      rider_zone: { id: zoneOf(at(-1), ZONE_KM), waiting_orders: 0, free_slots: 1, pressure: 0.5 },
      order_zone: { id: zoneOf(at(0), ZONE_KM), waiting_orders: 0, free_slots: 0, pressure: 1 },
      candidates: 2,
      held_riders: 0,
    });
    expect(selection.distance_km).toBeCloseTo(1.5, 1);

    // The demand next door is gone, so the same rider is an ordinary neighbour.
    await prisma.order.updateMany({
      where: { id: { in: waiting } },
      data: { status: 'CANCELLED', dispatchStatus: 'NOT_QUEUED' },
    });
    const [second] = (await ordersAt(at(0), 1)) as [string];
    await dispatch(second);
    expect(await riderOf(second)).toBe(near);
  });

  it('01 the same riders without surge: the nearest one wins', async () => {
    const [near] = await ridersAt([at(1, -0.9), at(-1, 0.5)]);
    const [order] = await ordersAt(at(0), 1);
    await ordersAt(at(1, 0.5), 10);
    await dispatch(order!, { SURGE_ENABLED: false });
    expect(await riderOf(order!)).toBe(near);
    expect(await selectionOf(order!)).toMatchObject({
      surge_penalty_km: 0,
      candidates: 2,
      held_riders: 0,
    });
  });

  it('01 a penalty never excludes the only rider', async () => {
    const [only] = await ridersAt([at(1, -0.9)]);
    const [order] = await ordersAt(at(0), 1);
    await ordersAt(at(1, 0.5), 30);
    await dispatch(order!);
    expect(await riderOf(order!)).toBe(only);
    const selection = await selectionOf(order!);
    expect(selection.surge_penalty_km).toBe(env.SURGE_MAX_PENALTY_KM);
    expect(selection.score_km).toBeCloseTo(selection.distance_km + env.SURGE_MAX_PENALTY_KM, 2);
  });

  it('02 riders of a quiet zone help a busy one whose own rider is full', async () => {
    const [own, helper] = (await ridersAt([at(0), at(-1), at(-1, -0.1)])) as [string, string];
    const [first, second] = (await ordersAt(at(0), 7)) as [string, string];
    await dispatch(first);
    expect(await riderOf(first)).toBe(own);
    await dispatch(second);
    expect(await riderOf(second)).toBe(helper);
    expect(await selectionOf(second)).toMatchObject({
      surge_penalty_km: 0,
      rider_zone: {
        id: zoneOf(at(-1), ZONE_KM),
        waiting_orders: 0,
        free_slots: 2,
        pressure: 0.333,
      },
      order_zone: { id: zoneOf(at(0), ZONE_KM), waiting_orders: 5, free_slots: 0, pressure: 6 },
    });
  });

  it('04 the nearest rider wins when demand is comparable', async () => {
    const [near, , own] = await ridersAt([at(1, -0.9), at(-1, 0.5), at(0, 0.95)]);
    const [order] = await ordersAt(at(0, 0.6), 1);
    await ordersAt(at(1), 1);
    // 0.5 km to the rider next door, 0.35 km to the one in the order's own zone.
    await dispatch(order!);
    expect(await riderOf(order!)).toBe(own);
    const [other] = await ordersAt(at(0, 0.6), 1);
    await dispatch(other!);
    expect(await riderOf(other!)).toBe(near);
  });

  it('05, 06, 07 full, silent, unknown and disabled riders count neither way', async () => {
    const points = [at(0), at(0, 0.1), at(0, 0.2), at(0, 0.3), at(0, 0.9)];
    const [full, silent, unknown, disabled, free] = (await ridersAt(points)) as [
      string,
      string,
      string,
      string,
      string,
    ];
    const [taken, order] = (await ordersAt(at(0), 2)) as [string, string];
    await dispatch(taken);
    expect(await riderOf(taken)).toBe(full);
    await pretendLastSeen(redis, [silent], 61);
    expect(await redis.zrem(RIDER_LAST_SEEN_KEY, unknown)).toBe(1);
    await prisma.rider.update({ where: { userId: disabled }, data: { isActive: false } });
    await dispatch(order);
    expect(await riderOf(order)).toBe(free);
    expect((await selectionOf(order)).order_zone.free_slots).toBe(1);
  });

  it('08 a quiet zone keeps riders for its own orders on the first search only', async () => {
    const [rider] = await ridersAt([at(1)]);
    const [quiet] = await ordersAt(at(1), 1);
    const hot = await ordersAt(at(0), 6);
    const logs = captureLogs();
    await dispatch(hot[0]!);
    logs.restore();
    expect(await riderOf(hot[0]!)).toBeNull();
    // Holding a rider back says nothing about the chances of the order, so no retry is used up.
    const waiting = await readOrder(hot[0]!);
    expect(waiting).toMatchObject({
      dispatchStatus: 'WAITING_FOR_RIDER',
      dispatchAttemptCount: 0,
    });
    const delayMs = waiting.nextDispatchAt!.getTime() - Date.now();
    expect(delayMs).toBeGreaterThan(3000);
    expect(delayMs).toBeLessThanOrEqual(5000);
    const requests = await prisma.outboxEvent.findMany({
      where: { aggregateId: hot[0]!, eventType: 'dispatch.requested' },
    });
    expect(requests.map((request) => request.availableAt)).toEqual([waiting.nextDispatchAt]);
    expect(logs.records.some((record) => record.held_riders === 1)).toBe(true);

    // The quiet order did not come, so the second search takes the rider.
    await dispatch(hot[0]!);
    expect(await riderOf(hot[0]!)).toBe(rider);
    await prisma.$executeRaw`UPDATE offers SET expires_at = NOW() WHERE rider_id = ${rider}::uuid`;
    await expireDueOffers({ prisma, redis, env });

    // Without a rider in reach, a search counts again, although the held one did not.
    await prisma.order.update({
      where: { id: hot[0]! },
      data: { dispatchStatus: 'WAITING_FOR_RIDER' },
    });
    await dispatch(hot[0]!);
    expect(await riderOf(hot[0]!)).toBeNull();
    expect((await readOrder(hot[0]!)).dispatchAttemptCount).toBe(1);

    await dispatch(hot[1]!);
    expect(await riderOf(hot[1]!)).toBeNull();
    await dispatch(quiet!);
    expect(await riderOf(quiet!)).toBe(rider);
  });

  it.each(['expired', 'rejected', 'offline'])(
    '13 holds riders back once per round, not again after an offer that %s',
    async (ending) => {
      const [first, second] = (await ridersAt([at(1), at(1, 0.1)])) as [string, string];
      await ordersAt(at(1), 2);
      const [hot] = await ordersAt(at(0), 8);
      await dispatch(hot!);
      expect(await riderOf(hot!)).toBeNull();
      await dispatch(hot!);
      const taker = (await riderOf(hot!))!;
      expect([first, second]).toContain(taker);

      const offer = await prisma.offer.findFirstOrThrow({ where: { orderId: hot! } });
      const token = await signAccessToken({ userId: taker, role: 'RIDER' }, env, 600);
      const answer = (action: 'accept' | 'reject') =>
        postOffer(app, { id: taker, token }, offer.id, action);
      if (ending === 'rejected') {
        expect((await answer('reject')).status).toBe(200);
      } else {
        if (ending === 'offline') {
          expect((await answer('accept')).status).toBe(200);
          await pretendObservedFor(redis, 120);
          await pretendLastSeen(redis, [taker], 61);
        } else {
          await prisma.offer.update({ where: { id: offer.id }, data: { expiresAt: new Date() } });
        }
        await expireDueOffers({ prisma, redis, env });
      }
      expect(await readOrder(hot!)).toMatchObject({
        dispatchStatus: 'QUEUED',
        dispatchAttemptCount: 0,
      });

      // The other rider is needed at home just as much as before, but this order had its wait.
      await dispatch(hot!);
      expect(await riderOf(hot!)).toBe(taker === first ? second : first);
    },
  );

  it('08 a search without any rider still uses up a retry', async () => {
    const [order] = await ordersAt(at(0), 1);
    await dispatch(order!);
    expect(await readOrder(order!)).toMatchObject({
      dispatchStatus: 'WAITING_FOR_RIDER',
      dispatchAttemptCount: 1,
    });
  });

  it('08 a busy zone cannot take the riders a quiet zone needs', async () => {
    const hotRiders = await ridersAt([at(0), at(0, 0.1), at(0, 0.2)]);
    const quietRiders = await ridersAt(
      Array.from({ length: 12 }, (_, index) => at(1, -0.9 + index * 0.1)),
    );
    const hot = await ordersAt(at(0), 30);
    const quiet = await ordersAt(at(1), 5);
    for (const id of [...hot, ...quiet]) {
      await dispatch(id);
    }
    const hotTakers = (await Promise.all(hot.map(riderOf))).filter((id) => id !== null);
    const quietTakers = await Promise.all(quiet.map(riderOf));
    expect(hotTakers).toHaveLength(10);
    expect(hotTakers).toEqual(expect.arrayContaining(hotRiders));
    for (const rider of quietTakers) {
      expect(quietRiders).toContain(rider);
    }
  });

  it('09 parallel dispatch over uneven zones keeps every guarantee', async () => {
    const deadlocks = await readDeadlocks(prisma);
    await ridersAt(
      Array.from({ length: 24 }, (_, index) => at((index % 3) - 1, (index % 8) * 0.1)),
      2,
    );
    const orders = [
      ...(await ordersAt(at(0), 40)),
      ...(await ordersAt(at(1), 10)),
      ...(await ordersAt(at(-1), 10)),
    ];
    for (let round = 0; round < 6; round += 1) {
      const queue = [...orders];
      await Promise.all(
        Array.from({ length: 12 }, async () => {
          for (let id = queue.shift(); id; id = queue.shift()) {
            await dispatch(id);
          }
        }),
      );
    }
    const offers = await prisma.offer.findMany({ where: { orderId: { in: orders } } });
    expect(offers).toHaveLength(48);
    expect(new Set(offers.map((offer) => offer.orderId)).size).toBe(48);
    await expectLoadsIntact(prisma);
    expect(await readDeadlocks(prisma)).toBe(deadlocks);
  }, 60_000);

  it('10 uses the nearest rider alone when demand cannot be read', async () => {
    const [near] = await ridersAt([at(1, -0.9), at(-1, 0.5)]);
    const [order] = await ordersAt(at(0), 1);
    await ordersAt(at(1, 0.5), 10);
    let refused = 0;
    const broken = new Proxy(prisma, {
      get(target, key) {
        const value = Reflect.get(target, key, target) as unknown;
        if (key === '$queryRaw') {
          return (parts: TemplateStringsArray, ...values: unknown[]) => {
            if (parts.join('').includes('AS partners')) {
              refused += 1;
              return Promise.reject(new Error('demand query failed'));
            }
            return target.$queryRaw(parts, ...values);
          };
        }
        return typeof value === 'function' ? (value.bind(target) as unknown) : value;
      },
    });
    const logs = captureLogs();
    await dispatch(order!, {}, broken);
    logs.restore();
    expect(refused).toBe(1);
    expect(await riderOf(order!)).toBe(near);
    expect(
      logs.records.filter((record) => record.msg.includes('could not read demand')),
    ).toHaveLength(1);
    expect(await selectionOf(order!)).toMatchObject({ surge_penalty_km: 0, rider_load: null });
  });

  it('10 works in a zone without any other order or rider', async () => {
    const [rider] = await ridersAt([at(2, -0.9)]);
    const [order] = await ordersAt(at(0), 1);
    await dispatch(order!);
    expect(await riderOf(order!)).toBe(rider);
    expect((await selectionOf(order!)).order_zone).toMatchObject({
      waiting_orders: 0,
      free_slots: 0,
      pressure: 1,
    });
  });

  it('11 a Redis outage delays dispatch without using up a retry', async () => {
    const proxy = await startCuttableProxy(fixture.redisUrl);
    const flaky = new Redis(proxy.url, {
      maxRetriesPerRequest: 0,
      retryStrategy: () => 50,
      lazyConnect: true,
    });
    flaky.on('error', () => undefined);
    try {
      const [rider] = await ridersAt([at(0)]);
      const [held, order] = (await ordersAt(at(0), 2)) as [string, string];
      await ridersAt([at(0, 0.5)]);
      await dispatch(held);
      expect(await riderOf(held)).toBe(rider);
      proxy.cut();
      await dispatch(order, {}, prisma, flaky);
      expect(await riderOf(order)).toBeNull();
      expect(await readOrder(order)).toMatchObject({
        dispatchStatus: 'WAITING_FOR_RIDER',
        dispatchAttemptCount: 0,
      });
      expect(await riderOf(held)).toBe(rider);
      proxy.restore();
      await dispatch(order);
      expect(await riderOf(order)).not.toBeNull();
    } finally {
      flaky.disconnect();
      await proxy.close();
    }
  });

  it('11 lost Redis data leaves offers alone, and pings bring riders back', async () => {
    const { riders } = await seedActors(app, { riders: 2 });
    await ping(riders[0]!.id, at(0));
    const [held, order] = (await ordersAt(at(0), 2)) as [string, string];
    await dispatch(held);
    const offer = await prisma.offer.findFirstOrThrow({ where: { orderId: held } });
    expect((await postOffer(app, riders[0]!, offer.id, 'accept')).status).toBe(200);

    await redis.flushdb();
    expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(0);
    await dispatch(order);
    expect(await riderOf(order)).toBeNull();
    expect((await readOrder(held)).assignedRiderId).toBe(riders[0]!.id);
    await Promise.all(riders.map((rider) => ping(rider.id, at(0))));
    await dispatch(order);
    // The first rider is full, which PostgreSQL still knows.
    expect(await riderOf(order)).toBe(riders[1]!.id);
  });

  describe('at the edges of the map', () => {
    /** A point the given kilometres away, with a longitude between -180 and 180. */
    const move = (from: Point, north: number, east: number): Point => {
      const lat = from.lat + north / KM_PER_DEGREE;
      const lng = from.lng + east / (KM_PER_DEGREE * Math.cos((from.lat * Math.PI) / 180));
      return { lat, lng: lng > 180 ? lng - 360 : lng < -180 ? lng + 360 : lng };
    };
    const edges: Array<[string, Point]> = [
      ['just west of the 180th meridian', { lat: -16.8, lng: 179.999 }],
      ['just east of the 180th meridian', { lat: -16.8, lng: -179.999 }],
      ['at exactly 180 degrees', { lat: 52, lng: 180 }],
      ['at exactly -180 degrees', { lat: 52, lng: -180 }],
      ['at the northern limit', { lat: REDIS_GEO_MAX_LATITUDE, lng: 25 }],
      ['at the southern limit and 180 degrees', { lat: REDIS_GEO_MIN_LATITUDE, lng: 180 }],
    ];
    const inward = (point: Point): number => (point.lat > 0 ? -1 : 1);

    it.each(edges)('14 finds riders on every side %s', async (_name, pickup) => {
      const points = [
        pickup,
        move(pickup, 0, 2),
        move(pickup, 0, -2),
        move(pickup, inward(pickup) * 2, 0),
      ];
      for (const point of points) {
        await redis.flushdb();
        const [rider] = await ridersAt([point]);
        const [order] = await ordersAt(pickup, 1);
        await dispatch(order!);
        expect(await riderOf(order!)).toBe(rider);
        expect((await selectionOf(order!)).distance_km).toBeLessThan(2.05);
        await prisma.offer.updateMany({
          where: { orderId: order! },
          data: { expiresAt: new Date() },
        });
        await expireDueOffers({ prisma, redis, env });
        await prisma.order.update({ where: { id: order! }, data: { status: 'CANCELLED' } });
      }
    });

    it.each(edges)('14 batches and counts demand on both sides %s', async (_name, pickup) => {
      const [west, east] = [move(pickup, 0, -0.15), move(pickup, 0, 0.15)];
      const customer = move(pickup, inward(pickup) * 3, 0);
      const [rider] = await ridersAt([west], 2);
      const orders = [(await ordersAt(west, 1))[0]!, (await ordersAt(east, 1))[0]!];
      await prisma.order.updateMany({
        where: { id: { in: orders } },
        data: { deliveryLat: customer.lat, deliveryLng: customer.lng },
      });
      // Alone first, because the partner of a batch no longer counts as waiting.
      await dispatch(orders[0]!, { DISPATCH_BATCHING_ENABLED: false });
      expect((await selectionOf(orders[0]!)).order_zone.waiting_orders).toBe(1);
      await prisma.offer.deleteMany({ where: { orderId: { in: orders } } });
      await prisma.rider.update({ where: { userId: rider! }, data: { activeLoad: 0 } });

      await dispatch(orders[0]!);
      const offers = await prisma.offer.findMany({ where: { orderId: { in: orders } } });
      expect(offers.map((offer) => offer.riderId)).toEqual([rider, rider]);
      expect(new Set(offers.map((offer) => offer.batchId)).size).toBe(1);
      await prisma.order.updateMany({
        where: { id: { in: orders } },
        data: { status: 'CANCELLED' },
      });
      await prisma.offer.updateMany({
        where: { orderId: { in: orders } },
        data: { status: 'CANCELLED', reservationReleasedAt: new Date() },
      });
      await prisma.rider.update({ where: { userId: rider! }, data: { activeLoad: 0 } });
    });
  });

  it('12 the number of statements does not grow with riders, orders or zones', async () => {
    const counting = createCountingPrisma(fixture.databaseUrl);
    try {
      const measure = async (riders: number, waiting: number, options = {}): Promise<number> => {
        await redis.flushdb();
        base = uniqueNear();
        await ridersAt(
          Array.from({ length: riders }, (_, index) =>
            at([0, 1, -1][index % 3]!, (index % 10) * 0.05),
          ),
          2,
        );
        const [order] = await ordersAt(at(0), 1);
        for (const zone of [-1, 0, 1]) {
          await ordersAt(at(zone), waiting);
        }
        counting.reset();
        await dispatch(order!, options, counting.prisma);
        const statements = counting.statements();
        expect(await riderOf(order!)).not.toBeNull();
        return statements;
      };
      await measure(1, 1);
      const small = await measure(1, 1);
      const large = await measure(120, 100);
      const off = { SURGE_ENABLED: false, DISPATCH_BATCHING_ENABLED: false };
      const without = await measure(120, 100, off);
      expect(large).toBe(small);
      expect(large).toBe(without + 1);
    } finally {
      await counting.prisma.$disconnect();
    }
  }, 60_000);
});
