import { randomUUID } from 'node:crypto';
import type { Prisma, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { Env } from '../src/config/env.js';
import { TRACKING_EVENTS_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { startOfferExpiryLoop } from '../src/workers/offer-expiry.worker.js';
import {
  captureLogs,
  createCountingPrisma,
  expectLoadsIntact,
  openDispatchFixture,
  pingRiders,
  pretendLastSeen,
  pretendObservedFor,
  readDeadlocks,
  sleep,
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

const KM = 1 / 111.195;

type Point = { north: number; east?: number };
type NewOrder = {
  pickup?: Point;
  delivery: Point;
  customer?: number;
  dispatchStatus?: 'QUEUED' | 'EXHAUSTED';
};
type Pair = {
  actors: SeededActors;
  rider: Actor;
  orders: [string, string];
  /** Offers of `orders`, in the same sequence. */
  offers: [string, string];
};

/** Two orders whose routes fit are offered to one rider together, who answers each on its own. */
describe('order batching', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let api: RunningApi;
  const clients: TrackingClient[] = [];

  beforeAll(async () => {
    fixture = await openDispatchFixture(10, { EVAL_RATE_LIMIT_PER_MINUTE: '100000' });
    ({ prisma, redis, env } = fixture);
    api = await startApi({ prisma, redis, env });
  }, 60_000);

  afterAll(async () => {
    await api?.close();
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await redis.flushdb();
    return async () => {
      clients.splice(0).forEach((client) => client.leave());
      await expectConsistent();
    };
  });

  const seed = (riders = 1, capacity = 2): Promise<SeededActors> =>
    seedActors(api.app, { riders, capacity, customers: 2 });

  function at(near: { lat: number; lng: number }, point: Point): { lat: number; lng: number } {
    return {
      lat: near.lat + point.north * KM,
      lng: near.lng + ((point.east ?? 0) * KM) / Math.cos((near.lat * Math.PI) / 180),
    };
  }

  /** Paid READY orders, each with a restaurant of its own at `pickup`. */
  async function insertOrders(actors: SeededActors, orders: NewOrder[]): Promise<string[]> {
    const ids: string[] = [];
    for (const order of orders) {
      const { restaurants } = await seedActors(api.app, { restaurants: 1 });
      const restaurant = restaurants[0]!;
      actors.restaurants.push(restaurant);
      const pickup = at(actors.near, order.pickup ?? { north: 0 });
      const delivery = at(actors.near, order.delivery);
      await prisma.restaurant.update({ where: { userId: restaurant.id }, data: pickup });
      const created = await prisma.order.create({
        data: {
          customerId: actors.customers[order.customer ?? 0]!.id,
          restaurantId: restaurant.id,
          status: 'READY',
          paymentStatus: 'SUCCEEDED',
          dispatchStatus: order.dispatchStatus ?? 'QUEUED',
          totalPaise: 100,
          deliveryLine1: 'Test Road',
          deliveryLat: delivery.lat,
          deliveryLng: delivery.lng,
          readyAt: new Date(),
        },
      });
      ids.push(created.id);
    }
    return ids;
  }

  const dispatch = (
    orderId: string,
    options: { env?: Partial<Env>; retryAt?: string; eventId?: string } = {},
  ): Promise<void> =>
    handleDispatchRequested({
      prisma,
      redis,
      env: { ...env, ...options.env },
      orderId,
      eventId: options.eventId ?? randomUUID(),
      retryAt: options.retryAt,
    });

  const offersOf = (orderIds: string[]) =>
    prisma.offer.findMany({
      where: { orderId: { in: orderIds } },
      orderBy: [{ createdAt: 'asc' }, { batchPosition: 'asc' }],
    });
  const readOrders = (orderIds: string[]) =>
    Promise.all(orderIds.map((id) => prisma.order.findUniqueOrThrow({ where: { id } })));
  const loadOf = async (riderId: string): Promise<number> =>
    (await prisma.rider.findUniqueOrThrow({ where: { userId: riderId } })).activeLoad;
  const eventsOf = (orderId: string, eventType: string) =>
    prisma.orderEvent.findMany({ where: { orderId, eventType }, orderBy: { sequence: 'asc' } });
  /** Dispatch requests written for an order. */
  const requestsOf = (orderId: string) =>
    prisma.outboxEvent.findMany({
      where: { aggregateId: orderId, eventType: 'dispatch.requested' },
      orderBy: { createdAt: 'asc' },
    });
  const listOffers = async (
    rider: Actor,
  ): Promise<Array<{ offer_id: string; order_id: string }>> => {
    const response = await request(api.app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(response.status).toBe(200);
    return response.body.offers as Array<{ offer_id: string; order_id: string }>;
  };
  const restaurantOf = async (actors: SeededActors, orderId: string): Promise<Actor> => {
    const [order] = await readOrders([orderId]);
    return actors.restaurants.find((entry) => entry.id === order!.restaurantId)!;
  };
  const cancel = async (actors: SeededActors, orderId: string): Promise<number> =>
    (
      await postStatus(
        api.app,
        await restaurantOf(actors, orderId),
        orderId,
        'CANCELLED',
        'Out of stock',
      )
    ).status;

  /** One rider with a pending batch of two compatible orders. */
  async function offerPair(riders = 1): Promise<Pair> {
    const actors = await seed(riders);
    const ids = await insertOrders(actors, [
      { delivery: { north: 3 }, customer: 0 },
      { delivery: { north: 3, east: 0.2 }, customer: 1 },
    ]);
    await pingRiders(
      redis,
      actors.riders.map((rider) => rider.id),
      actors.near,
      (index) => index * 0.001,
    );
    await dispatch(ids[0]!);
    const offers = await offersOf(ids);
    expect(offers).toHaveLength(2);
    expect(offers[0]!.batchId).not.toBeNull();
    const offerFor = (orderId: string): string =>
      offers.find((offer) => offer.orderId === orderId)!.id;
    return {
      actors,
      rider: actors.riders.find((rider) => rider.id === offers[0]!.riderId)!,
      orders: ids as [string, string],
      offers: [offerFor(ids[0]!), offerFor(ids[1]!)],
    };
  }

  async function expectReleased(pair: Pair, status: string): Promise<void> {
    for (const offer of await offersOf(pair.orders)) {
      expect(offer).toMatchObject({ status });
      expect(offer.reservationReleasedAt).not.toBeNull();
    }
    for (const order of await readOrders(pair.orders)) {
      expect(order).toMatchObject({
        status: 'READY',
        dispatchStatus: 'QUEUED',
        assignedRiderId: null,
        nextDispatchAt: null,
      });
      expect(await requestsOf(order.id)).toHaveLength(1);
    }
    expect(await loadOf(pair.rider.id)).toBe(0);
  }

  /** What must hold in the whole database after any sequence of actions. */
  async function expectConsistent(): Promise<void> {
    await expectLoadsIntact(prisma);
    const malformed = await prisma.$queryRaw`
      SELECT batch_id FROM offers WHERE batch_id IS NOT NULL GROUP BY batch_id
      HAVING COUNT(*) <> 2 OR COUNT(DISTINCT rider_id) <> 1 OR COUNT(DISTINCT order_id) <> 2
        OR COUNT(DISTINCT created_at) <> 1`;
    expect(malformed).toEqual([]);
    const misassigned = await prisma.$queryRaw`
      SELECT o.id FROM orders o
      LEFT JOIN offers f ON f.order_id = o.id AND f.status = 'ACCEPTED'
      WHERE o.status IN ('READY', 'PICKED_UP') AND o.assigned_rider_id IS DISTINCT FROM f.rider_id`;
    expect(misassigned).toEqual([]);
    const batchedTwice = await prisma.$queryRaw`
      SELECT order_id FROM offers WHERE batch_id IS NOT NULL
      GROUP BY order_id, dispatch_round HAVING COUNT(*) > 1`;
    expect(batchedTwice).toEqual([]);
    const negative = await prisma.rider.count({ where: { activeLoad: { lt: 0 } } });
    expect(negative).toBe(0);
  }

  describe('making a batch', () => {
    it('01 offers two compatible READY orders to one rider and records why', async () => {
      const actors = await seed(2);
      // B lies one kilometre before A on the way, so it is picked up first although A is dispatched.
      const [a, b] = (await insertOrders(actors, [
        { delivery: { north: 4 } },
        { pickup: { north: -1 }, delivery: { north: 3.5 }, customer: 1 },
      ])) as [string, string];
      await pingRiders(
        redis,
        actors.riders.map((rider) => rider.id),
        actors.near,
      );
      await dispatch(a);

      const offers = await offersOf([a, b]);
      expect(offers.map((offer) => [offer.orderId, offer.batchPosition, offer.status])).toEqual([
        [b, 1, 'PENDING'],
        [a, 2, 'PENDING'],
      ]);
      expect(offers[0]!.batchId).toBe(offers[1]!.batchId);
      expect(offers[0]!.riderId).toBe(offers[1]!.riderId);
      expect(offers[0]!.expiresAt).toEqual(offers[1]!.expiresAt);
      expect(offers[0]!.expiresAt.getTime() - offers[0]!.createdAt.getTime()).toBe(30_000);
      expect(offers[1]!.pickupTravelMinutes!).toBeGreaterThan(offers[0]!.pickupTravelMinutes!);
      expect(await loadOf(offers[0]!.riderId)).toBe(2);
      for (const offer of offers) {
        const [event, ...more] = await eventsOf(offer.orderId, 'dispatch.offer_created');
        expect(more).toEqual([]);
        expect(event!.payload).toMatchObject({
          offer_id: offer.id,
          rider_id: offer.riderId,
          selection: {
            distance_km: expect.any(Number) as number,
            score_km: expect.any(Number) as number,
            rider_load: 0,
            rider_capacity: 2,
            candidates: 2,
            batch_position: offer.batchPosition,
            batch: { id: offer.batchId, detour_km: expect.any(Number) as number },
          },
        });
        const { selection } = event!.payload as { selection: { batch: { saved_km: number } } };
        expect(selection.batch.saved_km).toBeCloseTo(3.5, 1);
        expect(
          await prisma.outboxEvent.count({
            where: { aggregateId: offer.orderId, eventType: 'dispatch.offer_created' },
          }),
        ).toBe(1);
      }
    });

    it.each<[string, NewOrder, Point?]>([
      ['opposite customers', { delivery: { north: -3 } }],
      ['restaurants too far apart', { pickup: { north: 0, east: 4 }, delivery: { north: 3 } }],
      ['a detour above the limit', { delivery: { north: 5, east: 5 } }, { north: 5 }],
      ['an exhausted partner', { delivery: { north: 3 }, dispatchStatus: 'EXHAUSTED' }],
    ])('02 keeps orders apart: %s', async (_name, partner, own = { north: 3 }) => {
      const actors = await seed(2);
      const [a, b] = (await insertOrders(actors, [{ delivery: own }, partner])) as [string, string];
      await pingRiders(
        redis,
        actors.riders.map((rider) => rider.id),
        actors.near,
      );
      await dispatch(a);
      const offers = await offersOf([a, b]);
      expect(offers).toHaveLength(1);
      expect(offers[0]).toMatchObject({ orderId: a, batchId: null, batchPosition: null });
      expect(await loadOf(offers[0]!.riderId)).toBe(1);
    });

    it('02 offers no batch to a rider who is too far from the second restaurant', async () => {
      const actors = await seed(2);
      const [a, b] = (await insertOrders(actors, [
        { delivery: { north: 5 } },
        { pickup: { north: 1.5 }, delivery: { north: 5 } },
      ])) as [string, string];
      const [edge, middle] = actors.riders as [Actor, Actor];
      // 4 km from the first restaurant and 5.5 km from the second one, with a radius of 5 km.
      await pingRiders(redis, [edge.id], at(actors.near, { north: -4 }));
      await dispatch(a);
      const alone = await offersOf([a, b]);
      expect(alone).toHaveLength(1);
      expect(alone[0]).toMatchObject({ orderId: a, riderId: edge.id, batchId: null });

      // The same two trips do make a batch for a rider within reach of both.
      const again = await insertOrders(actors, [
        { delivery: { north: 5 } },
        { pickup: { north: 1.5 }, delivery: { north: 5 } },
      ]);
      await prisma.order.update({ where: { id: b }, data: { dispatchStatus: 'EXHAUSTED' } });
      await pingRiders(redis, [middle.id], actors.near);
      await dispatch(again[0]!);
      const batch = await offersOf(again);
      expect(batch.map((offer) => offer.riderId)).toEqual([middle.id, middle.id]);
      expect(batch[0]!.batchId).not.toBeNull();
    });

    it('03 never offers a batch to a rider with capacity 1', async () => {
      const actors = await seed(1, 1);
      const ids = await insertOrders(actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ]);
      await pingRiders(redis, [actors.riders[0]!.id], actors.near);
      await dispatch(ids[0]!);
      await dispatch(ids[1]!);
      const offers = await offersOf(ids);
      expect(offers).toHaveLength(1);
      expect(offers[0]!.batchId).toBeNull();
      expect((await readOrders([ids[1]!]))[0]).toMatchObject({
        dispatchStatus: 'WAITING_FOR_RIDER',
      });
    });

    it.each([2, 3])(
      '04, 05 a rider with capacity %i gets one batch of two, never three',
      async (capacity) => {
        const actors = await seed(1, capacity);
        const ids = await insertOrders(
          actors,
          Array.from({ length: 5 }, () => ({ delivery: { north: 3 } })),
        );
        await pingRiders(redis, [actors.riders[0]!.id], actors.near);
        for (const id of ids) {
          await dispatch(id);
        }
        const offers = await offersOf(ids);
        expect(offers).toHaveLength(capacity);
        expect(offers.filter((offer) => offer.batchId)).toHaveLength(2);
        expect(await loadOf(actors.riders[0]!.id)).toBe(capacity);
      },
    );

    it('04 a rider who already carries an order gets no batch', async () => {
      const actors = await seed(1, 4);
      const ids = await insertOrders(
        actors,
        Array.from({ length: 3 }, () => ({ delivery: { north: 3 } })),
      );
      await pingRiders(redis, [actors.riders[0]!.id], actors.near);
      await dispatch(ids[0]!, { env: { DISPATCH_BATCHING_ENABLED: false } });
      await dispatch(ids[1]!);
      expect((await offersOf(ids)).map((offer) => offer.batchId)).toEqual([null, null]);
    });

    it('05, 06 the database refuses a third order, a repeated order and a wrong shape', async () => {
      const actors = await seed(1, 4);
      const ids = await insertOrders(
        actors,
        Array.from({ length: 3 }, () => ({ delivery: { north: 3 } })),
      );
      const batchId = randomUUID();
      const insert = (
        orderId: string,
        data: Partial<Prisma.OfferUncheckedCreateInput>,
      ): Promise<unknown> =>
        prisma.offer.create({
          data: {
            orderId,
            riderId: actors.riders[0]!.id,
            dispatchRound: 0,
            // Ended, so that the rule of one active offer per order does not answer first.
            status: 'REJECTED',
            expiresAt: new Date(),
            reservationReleasedAt: new Date(),
            batchId,
            ...data,
          },
        });
      await insert(ids[0]!, { batchPosition: 1 });
      await expect(insert(ids[0]!, { batchPosition: 2 })).rejects.toThrow(/batch_id.*order_id/s);
      await insert(ids[1]!, { batchPosition: 2 });
      await expect(insert(ids[2]!, { batchPosition: 3 })).rejects.toThrow(/offers_batch_shape/);
      await expect(insert(ids[2]!, { batchPosition: 0 })).rejects.toThrow(/offers_batch_shape/);
      await expect(insert(ids[2]!, {})).rejects.toThrow(/offers_batch_shape/);
      await expect(insert(ids[2]!, { batchId: null, batchPosition: 1 })).rejects.toThrow(
        /offers_batch_shape/,
      );
      await expect(insert(ids[2]!, { batchId: null, confirmedAt: new Date() })).rejects.toThrow(
        /offers_batch_shape/,
      );
      for (const batchPosition of [1, 2]) {
        await expect(insert(ids[2]!, { batchPosition })).rejects.toThrow(/batch_id.*position/s);
      }
      await prisma.offer.deleteMany({ where: { batchId } });
    });

    it('15 a lone order and a disabled feature give plain single offers', async () => {
      const actors = await seed(2);
      const [lone] = (await insertOrders(actors, [{ delivery: { north: 3 } }])) as [string];
      await pingRiders(
        redis,
        actors.riders.map((rider) => rider.id),
        actors.near,
      );
      await dispatch(lone);
      const [offer] = await offersOf([lone]);
      expect(offer).toMatchObject({ batchId: null, batchPosition: null, confirmedAt: null });
      const rider = actors.riders.find((entry) => entry.id === offer!.riderId)!;
      const accepted = await postOffer(api.app, rider, offer!.id, 'accept');
      expect(accepted.body).toEqual({ order_id: lone, offer_id: offer!.id, status: 'ASSIGNED' });
      expect(await listOffers(rider)).toEqual([]);
      expect((await postStatus(api.app, rider, lone, 'PICKED_UP')).status).toBe(200);
      expect((await postStatus(api.app, rider, lone, 'DELIVERED')).status).toBe(200);

      const pair = await insertOrders(actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ]);
      await dispatch(pair[0]!, { env: { DISPATCH_BATCHING_ENABLED: false } });
      const singles = await offersOf(pair);
      expect(singles).toHaveLength(1);
      expect(singles[0]!.batchId).toBeNull();
      const [event] = await eventsOf(pair[0]!, 'dispatch.offer_created');
      expect((event!.payload as { selection: object }).selection).not.toHaveProperty('batch');
    });

    it('18 falls back to a single offer when the batch cannot be written', async () => {
      const actors = await seed();
      const ids = await insertOrders(actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ]);
      await pingRiders(redis, [actors.riders[0]!.id], actors.near);
      await prisma.$executeRaw`
        CREATE FUNCTION refuse_batches() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'batches are broken'; END $$`;
      await prisma.$executeRaw`
        CREATE TRIGGER refuse_batches BEFORE INSERT ON offers FOR EACH ROW
        WHEN (NEW.batch_id IS NOT NULL) EXECUTE FUNCTION refuse_batches()`;
      const logs = captureLogs();
      try {
        await dispatch(ids[0]!);
      } finally {
        logs.restore();
        await prisma.$executeRaw`DROP FUNCTION refuse_batches CASCADE`;
      }
      const offers = await offersOf(ids);
      expect(offers).toHaveLength(1);
      expect(offers[0]).toMatchObject({ orderId: ids[0], batchId: null, status: 'PENDING' });
      expect((await readOrders([ids[0]!]))[0]!.dispatchAttemptCount).toBe(0);
      expect(logs.records.some((record) => record.msg.startsWith('Batch failed'))).toBe(true);
      expect((await readOrders([ids[1]!]))[0]).toMatchObject({ dispatchStatus: 'QUEUED' });
    });

    it('takes the same number of statements for 1 and for 80 possible partners', async () => {
      const counting = createCountingPrisma(fixture.databaseUrl);
      try {
        const measure = async (partners: number): Promise<number> => {
          const actors = await seed(10);
          const ids = await insertOrders(
            actors,
            Array.from({ length: partners + 1 }, () => ({ delivery: { north: 3 } })),
          );
          await pingRiders(
            redis,
            actors.riders.map((rider) => rider.id),
            actors.near,
          );
          counting.reset();
          await handleDispatchRequested({
            prisma: counting.prisma,
            redis,
            env,
            orderId: ids[0]!,
            eventId: randomUUID(),
          });
          const statements = counting.statements();
          expect((await offersOf(ids)).filter((offer) => offer.batchId)).toHaveLength(2);
          return statements;
        };
        await measure(1);
        const few = await measure(1);
        expect(await measure(80)).toBe(few);
        expect(few).toBeLessThanOrEqual(25);
      } finally {
        await counting.prisma.$disconnect();
      }
    });

    it('ignores a repeated Kafka event', async () => {
      const actors = await seed(3);
      const ids = await insertOrders(
        actors,
        Array.from({ length: 2 }, () => ({ delivery: { north: 3 } })),
      );
      await pingRiders(
        redis,
        actors.riders.map((rider) => rider.id),
        actors.near,
      );
      const eventId = randomUUID();
      await Promise.all([
        dispatch(ids[0]!, { eventId }),
        dispatch(ids[0]!, { eventId }),
        dispatch(ids[1]!),
      ]);
      const [offer] = await offersOf([ids[0]!]);
      const rider = actors.riders.find((entry) => entry.id === offer!.riderId)!;
      expect((await postOffer(api.app, rider, offer!.id, 'reject')).status).toBe(200);
      const before = (await offersOf(ids)).length;
      await dispatch(ids[0]!, { eventId });
      expect(await offersOf(ids)).toHaveLength(before);
    });
  });

  describe('concurrency', () => {
    it('07 dispatches 60 orders from parallel handlers without overlap or deadlock', async () => {
      const deadlocks = await readDeadlocks(prisma);
      const actors = await seed(25);
      const ids = await insertOrders(
        actors,
        Array.from({ length: 60 }, (_, index) => ({
          pickup: { north: (index % 5) * 0.2 },
          delivery: { north: 3 + (index % 7) * 0.1, east: (index % 3) * 0.3 },
        })),
      );
      await pingRiders(
        redis,
        actors.riders.map((rider) => rider.id),
        actors.near,
        (index) => index * 0.0005,
      );
      for (let round = 0; round < 6; round += 1) {
        const queue = [...ids];
        await Promise.all(
          Array.from({ length: 12 }, async () => {
            for (let id = queue.shift(); id; id = queue.shift()) {
              await dispatch(id);
            }
          }),
        );
      }
      const offers = await offersOf(ids);
      // 25 riders with two places each, and more orders than places.
      expect(offers).toHaveLength(50);
      expect(new Set(offers.map((offer) => offer.orderId)).size).toBe(50);
      expect(offers.filter((offer) => offer.batchId).length).toBeGreaterThanOrEqual(20);
      await expectConsistent();
      expect(await readDeadlocks(prisma)).toBe(deadlocks);
    }, 60_000);

    it('07 two orders that choose each other at the same moment end in valid offers', async () => {
      const deadlocks = await readDeadlocks(prisma);
      await Promise.all(
        Array.from({ length: 12 }, async () => {
          const actors = await seed(2);
          const ids = await insertOrders(actors, [
            { delivery: { north: 3 } },
            { delivery: { north: 3 } },
          ]);
          await pingRiders(
            redis,
            actors.riders.map((rider) => rider.id),
            actors.near,
          );
          await Promise.all(ids.map((id) => dispatch(id)));
          const offers = await offersOf(ids);
          expect(offers).toHaveLength(2);
          expect(new Set(offers.map((offer) => offer.orderId)).size).toBe(2);
        }),
      );
      expect(await readDeadlocks(prisma)).toBe(deadlocks);
    }, 60_000);

    const race = async (
      act: (pair: Pair, index: number) => Promise<void>,
      judge: (pair: Pair) => Promise<void>,
    ): Promise<void> => {
      const deadlocks = await readDeadlocks(prisma);
      const pairs: Pair[] = [];
      for (let index = 0; index < 16; index += 1) {
        pairs.push(await offerPair());
      }
      await Promise.all(pairs.map(act));
      for (const pair of pairs) {
        await judge(pair);
      }
      await expectConsistent();
      expect(await readDeadlocks(prisma)).toBe(deadlocks);
    };
    const statuses = async (pair: Pair): Promise<string[]> =>
      Promise.all(
        pair.offers.map(
          async (id) => (await prisma.offer.findUniqueOrThrow({ where: { id } })).status,
        ),
      );

    it('08 accepts both offers at once', async () => {
      await race(
        async ({ rider, offers }) => {
          const answers = await Promise.all(
            [...offers, ...offers].map((id) => postOffer(api.app, rider, id, 'accept')),
          );
          expect(answers.map((answer) => answer.status)).toEqual([200, 200, 200, 200]);
        },
        async (pair) => {
          for (const offer of await offersOf(pair.orders)) {
            expect(offer.status).toBe('ACCEPTED');
            expect(offer.acceptedAt).not.toBeNull();
          }
          for (const orderId of pair.orders) {
            expect(await eventsOf(orderId, 'dispatch.offer_accepted')).toHaveLength(1);
          }
          expect(await loadOf(pair.rider.id)).toBe(2);
        },
      );
    }, 60_000);

    it('08 accepts one offer while the other one is rejected', async () => {
      await race(
        async ({ rider, offers }) => {
          const answers = await Promise.all([
            sleep(Math.random() * 20).then(() => postOffer(api.app, rider, offers[0], 'accept')),
            sleep(Math.random() * 20).then(() => postOffer(api.app, rider, offers[1], 'reject')),
          ]);
          expect(answers.map((answer) => answer.status)).toEqual([200, 200]);
        },
        async (pair) => {
          expect(await statuses(pair)).toEqual(['ACCEPTED', 'REJECTED']);
          expect(await loadOf(pair.rider.id)).toBe(1);
          expect(await requestsOf(pair.orders[0])).toHaveLength(0);
          expect(await requestsOf(pair.orders[1])).toHaveLength(1);
        },
      );
    }, 60_000);

    it('08 either accepts or rejects an offer that gets both answers at once', async () => {
      await race(
        async ({ rider, offers }) => {
          const answers = await Promise.all(
            (['accept', 'reject'] as const).map((action) =>
              postOffer(api.app, rider, offers[0], action),
            ),
          );
          expect(answers.map((answer) => answer.status).sort()).toEqual([200, 409]);
        },
        async (pair) => {
          const [first, second] = await statuses(pair);
          expect(['ACCEPTED', 'REJECTED']).toContain(first);
          expect(second).toBe('PENDING');
          expect(await loadOf(pair.rider.id)).toBe(first === 'ACCEPTED' ? 2 : 1);
          expect(await requestsOf(pair.orders[0])).toHaveLength(first === 'ACCEPTED' ? 0 : 1);
        },
      );
    }, 60_000);

    it('08 accept against expiry at the deadline', async () => {
      const outcomes: string[] = [];
      await race(
        async ({ rider, orders, offers }, index) => {
          // From already due to almost two seconds, so that either side wins some of the races.
          await prisma.$executeRaw`
            UPDATE offers SET expires_at = clock_timestamp() + ${index * index * 8} * INTERVAL '1 ms'
            WHERE order_id = ANY(${[...orders]}::uuid[])`;
          let answered = false;
          const expire = async (): Promise<void> => {
            while (!answered) {
              expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
            }
          };
          const accept = async (): Promise<number> => {
            const answer = await postOffer(api.app, rider, offers[0], 'accept');
            answered = true;
            return answer.status;
          };
          const [status] = await Promise.all([accept(), expire()]);
          expect([200, 409]).toContain(status);
        },
        async (pair) => {
          await prisma.$executeRaw`
            UPDATE offers SET expires_at = LEAST(expires_at, clock_timestamp())
            WHERE order_id = ANY(${[...pair.orders]}::uuid[])`;
          expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
          const result = (await statuses(pair)).join();
          expect(['ACCEPTED,EXPIRED', 'EXPIRED,EXPIRED']).toContain(result);
          expect(await requestsOf(pair.orders[1])).toHaveLength(1);
          outcomes.push(result);
        },
      );
      for (const result of ['ACCEPTED,EXPIRED', 'EXPIRED,EXPIRED']) {
        expect(outcomes.filter((outcome) => outcome === result).length).toBeGreaterThan(1);
      }
    }, 60_000);

    it.each([0, 1])(
      '08 accept against cancelling order %i',
      async (cancelled) => {
        await race(
          async ({ actors, rider, orders, offers }) => {
            const restaurant = await restaurantOf(actors, orders[cancelled]!);
            const [answer, cancellation] = await Promise.all([
              sleep(Math.random() * 40).then(() => postOffer(api.app, rider, offers[0], 'accept')),
              sleep(Math.random() * 40).then(() =>
                postStatus(api.app, restaurant, orders[cancelled]!, 'CANCELLED', 'Closed'),
              ),
            ]);
            expect(cancellation.status).toBe(200);
            expect(cancelled === 1 ? [200] : [200, 409]).toContain(answer.status);
          },
          async (pair) => {
            const states = await statuses(pair);
            expect(states[cancelled]).toBe('CANCELLED');
            expect(states[1 - cancelled]).toBe(cancelled === 1 ? 'ACCEPTED' : 'PENDING');
            expect(await loadOf(pair.rider.id)).toBe(1);
          },
        );
      },
      60_000,
    );

    it('08 a storm of random actions keeps every rule and loses no order', async () => {
      const deadlocks = await readDeadlocks(prisma);
      const actors = await seed(10);
      const ids = await insertOrders(
        actors,
        Array.from({ length: 40 }, (_, index) => ({
          pickup: { north: (index % 4) * 0.3 },
          delivery: { north: 3 + (index % 5) * 0.2 },
        })),
      );
      const riderIds = actors.riders.map((rider) => rider.id);
      await pingRiders(redis, riderIds, actors.near);
      const roaming = { env: { DISPATCH_RIDER_COOLDOWN_SECONDS: 1 } };
      const until = Date.now() + 8000;
      const unexpected: unknown[] = [];
      const check = (status: number): void => {
        if (![200, 409, 403].includes(status)) {
          unexpected.push(status);
        }
      };
      const pick = <T>(list: T[]): T => list[Math.floor(Math.random() * list.length)]!;
      const loop = async (step: () => Promise<void>): Promise<void> => {
        while (Date.now() < until) {
          await step();
        }
      };
      await Promise.all([
        ...Array.from({ length: 4 }, () => loop(() => dispatch(pick(ids), roaming))),
        ...actors.riders.map((rider) =>
          loop(async () => {
            for (const offer of await listOffers(rider)) {
              const roll = Math.random();
              if (roll < 0.8) {
                const action = roll < 0.5 ? 'accept' : 'reject';
                check((await postOffer(api.app, rider, offer.offer_id, action)).status);
              }
              if (roll < 0.3) {
                check((await postStatus(api.app, rider, offer.order_id, 'PICKED_UP')).status);
                check((await postStatus(api.app, rider, offer.order_id, 'DELIVERED')).status);
              }
            }
            await sleep(20);
          }),
        ),
        loop(async () => {
          await prisma.$executeRaw`
            UPDATE offers SET expires_at = clock_timestamp() WHERE id IN (
              SELECT id FROM offers WHERE status = 'PENDING' ORDER BY random() LIMIT 1)`;
          expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
          await sleep(100);
        }),
        loop(async () => {
          check(await cancel(actors, pick(ids)));
          await sleep(700);
        }),
      ]);
      expect(unexpected).toEqual([]);
      await expectConsistent();
      const lost = await prisma.$queryRaw`
        SELECT o.id FROM orders o
        WHERE o.id = ANY(${ids}::uuid[]) AND o.status = 'READY' AND o.assigned_rider_id IS NULL
          AND o.dispatch_status <> 'EXHAUSTED'
          AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING')
          AND EXISTS (SELECT 1 FROM offers f WHERE f.order_id = o.id)
          AND NOT EXISTS (
            SELECT 1 FROM outbox_events e
            WHERE e.aggregate_id = o.id AND e.event_type = 'dispatch.requested'
              AND e.created_at >= (SELECT MAX(COALESCE(f.reservation_released_at, f.created_at))
                FROM offers f WHERE f.order_id = o.id))`;
      expect(lost).toEqual([]);
      expect(
        await prisma.offer.count({ where: { orderId: { in: ids }, batchId: { not: null } } }),
      ).toBeGreaterThan(4);
      expect(await readDeadlocks(prisma)).toBe(deadlocks);
    }, 60_000);
  });

  describe('answers', () => {
    it.each([0, 1] as const)(
      '09 rejecting offer %i ends only that one, and the other can still be accepted',
      async (index) => {
        const pair = await offerPair(2);
        const other = index === 0 ? 1 : 0;
        for (let attempt = 0; attempt < 2; attempt += 1) {
          const answer = await postOffer(api.app, pair.rider, pair.offers[index], 'reject');
          expect(answer.body).toEqual({ offer_id: pair.offers[index], status: 'REJECTED' });
          expect(await loadOf(pair.rider.id)).toBe(1);
          expect(await requestsOf(pair.orders[index])).toHaveLength(1);
        }
        expect(await requestsOf(pair.orders[other])).toHaveLength(0);
        expect(await listOffers(pair.rider)).toEqual([
          { offer_id: pair.offers[other], order_id: pair.orders[other] },
        ]);
        expect((await postOffer(api.app, pair.rider, pair.offers[index], 'accept')).status).toBe(
          409,
        );

        // The rejected order goes to another rider alone, while the first one still decides.
        await dispatch(pair.orders[index]);
        const next = (await offersOf([pair.orders[index]])).at(-1)!;
        expect(next).toMatchObject({ status: 'PENDING', batchId: null });
        expect(next.riderId).not.toBe(pair.rider.id);

        expect((await postOffer(api.app, pair.rider, pair.offers[other], 'accept')).status).toBe(
          200,
        );
        expect((await readOrders([pair.orders[other]]))[0]!.assignedRiderId).toBe(pair.rider.id);
        expect(await loadOf(pair.rider.id)).toBe(1);
        expect(await loadOf(next.riderId)).toBe(1);
      },
    );

    it('09 the place of a rejected offer is free at once, the other one stays reserved', async () => {
      const pair = await offerPair();
      await postOffer(api.app, pair.rider, pair.offers[0], 'reject');
      const more = await insertOrders(pair.actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ]);
      await dispatch(more[0]!);
      await dispatch(more[1]!);
      const offers = await offersOf(more);
      expect(offers).toHaveLength(1);
      expect(offers[0]).toMatchObject({ riderId: pair.rider.id, batchId: null });
      expect(await loadOf(pair.rider.id)).toBe(2);
      for (const id of [pair.offers[1], offers[0]!.id]) {
        expect((await postOffer(api.app, pair.rider, id, 'accept')).status).toBe(200);
      }
      expect(await loadOf(pair.rider.id)).toBe(2);
    });

    it('10 expiry releases both, queues both and starts the cooldown', async () => {
      const pair = await offerPair();
      await prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { expiresAt: new Date(Date.now() - 1000) },
      });
      expect(await listOffers(pair.rider)).toEqual([]);
      expect((await postOffer(api.app, pair.rider, pair.offers[1], 'accept')).status).toBe(409);
      expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
      await expectReleased(pair, 'EXPIRED');
      for (const orderId of pair.orders) {
        const [event] = await eventsOf(orderId, 'dispatch.offer_expired');
        expect(event!.payload).toMatchObject({ reason: 'OFFER_TIMEOUT' });
      }
      await dispatch(pair.orders[0]);
      expect(await offersOf(pair.orders)).toHaveLength(2);
    });

    const goOffline = async (rider: Actor): Promise<void> => {
      await pretendObservedFor(redis, 300);
      await pretendLastSeen(redis, [rider.id], 61);
    };

    it('11 a rider who goes offline loses a pending batch', async () => {
      const pair = await offerPair();
      await goOffline(pair.rider);
      await expireDueOffers({ prisma, redis, env });
      await expectReleased(pair, 'EXPIRED');
      const [event] = await eventsOf(pair.orders[1], 'dispatch.offer_expired');
      expect(event!.payload).toMatchObject({ reason: 'RIDER_OFFLINE' });
    });

    it('11 a rider who goes offline after accepting loses only orders not picked up', async () => {
      const both = await offerPair();
      for (const id of both.offers) {
        await postOffer(api.app, both.rider, id, 'accept');
      }
      const one = await offerPair();
      await postOffer(api.app, one.rider, one.offers[0], 'accept');
      expect((await postStatus(api.app, one.rider, one.orders[0], 'PICKED_UP')).status).toBe(200);
      await goOffline(both.rider);
      await goOffline(one.rider);
      await expireDueOffers({ prisma, redis, env });
      await expectReleased(both, 'CANCELLED');
      const [kept, given] = await readOrders(one.orders);
      expect(kept).toMatchObject({ status: 'PICKED_UP', assignedRiderId: one.rider.id });
      expect(given).toMatchObject({ status: 'READY', assignedRiderId: null });
      expect(await loadOf(one.rider.id)).toBe(1);
    });

    it('16 lists offers with exactly offer_id and order_id, in the order of pickup', async () => {
      const pair = await offerPair();
      const stored = await offersOf(pair.orders);
      expect(await listOffers(pair.rider)).toEqual(
        stored.map((offer) => ({ offer_id: offer.id, order_id: offer.orderId })),
      );
    });

    it('17 works for a rider who accepts every listed offer', async () => {
      const pair = await offerPair();
      for (const offer of await listOffers(pair.rider)) {
        const answer = await postOffer(api.app, pair.rider, offer.offer_id, 'accept');
        expect(answer.status).toBe(200);
        expect(answer.body).toEqual({ ...offer, status: 'ASSIGNED' });
      }
      for (const order of await readOrders(pair.orders)) {
        expect(order).toMatchObject({ assignedRiderId: pair.rider.id, dispatchStatus: 'ASSIGNED' });
      }
      expect(await listOffers(pair.rider)).toEqual([]);
    });

    it('17 works for a rider who takes one offer per poll', async () => {
      const pair = await offerPair();
      const [first, second] = await listOffers(pair.rider);
      expect((await postOffer(api.app, pair.rider, first!.offer_id, 'accept')).status).toBe(200);
      expect((await readOrders([second!.order_id]))[0]).toMatchObject({
        assignedRiderId: null,
        dispatchStatus: 'QUEUED',
      });
      expect(await loadOf(pair.rider.id)).toBe(2);
      expect(await listOffers(pair.rider)).toEqual([second]);
      expect((await postOffer(api.app, pair.rider, second!.offer_id, 'accept')).status).toBe(200);
      expect(await listOffers(pair.rider)).toEqual([]);
      await prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { expiresAt: new Date(Date.now() - 1000) },
      });
      await expireDueOffers({ prisma, redis, env });
      expect(await loadOf(pair.rider.id)).toBe(2);
    });

    it('17 gives back only the order that the rider declines after accepting the other', async () => {
      const pair = await offerPair(2);
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      const declined = await postOffer(api.app, pair.rider, pair.offers[1], 'reject');
      expect(declined.body).toEqual({ offer_id: pair.offers[1], status: 'REJECTED' });
      const [kept, given] = await readOrders(pair.orders);
      expect(kept!.assignedRiderId).toBe(pair.rider.id);
      expect(given).toMatchObject({ assignedRiderId: null, dispatchStatus: 'QUEUED' });
      expect(await requestsOf(pair.orders[1])).toHaveLength(1);
      expect(await loadOf(pair.rider.id)).toBe(1);
      // An accepted offer is final.
      expect((await postOffer(api.app, pair.rider, pair.offers[0], 'reject')).status).toBe(409);
      expect((await postStatus(api.app, pair.rider, pair.orders[1], 'PICKED_UP')).status).toBe(403);

      await dispatch(pair.orders[1]);
      const next = (await offersOf([pair.orders[1]])).at(-1)!;
      expect(next).toMatchObject({ status: 'PENDING', batchId: null });
      expect(next.riderId).not.toBe(pair.rider.id);
    });

    it('17 an ignored second offer expires and goes to another rider, the first one stays', async () => {
      const pair = await offerPair(2);
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(0);
      await prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { expiresAt: new Date(Date.now() - 1000) },
      });
      await expireDueOffers({ prisma, redis, env });
      expect((await offersOf(pair.orders)).map((offer) => offer.status).sort()).toEqual([
        'ACCEPTED',
        'EXPIRED',
      ]);
      expect(await requestsOf(pair.orders[0])).toHaveLength(0);
      expect(await requestsOf(pair.orders[1])).toHaveLength(1);
      const [event] = await eventsOf(pair.orders[1], 'dispatch.offer_expired');
      expect(event!.payload).toMatchObject({ reason: 'OFFER_TIMEOUT' });
      expect(await loadOf(pair.rider.id)).toBe(1);

      await dispatch(pair.orders[1]);
      const next = (await offersOf([pair.orders[1]])).at(-1)!;
      expect(next).toMatchObject({ status: 'PENDING', batchId: null });
      const other = pair.actors.riders.find((rider) => rider.id === next.riderId)!;
      expect(other.id).not.toBe(pair.rider.id);
      expect((await postOffer(api.app, other, next.id, 'accept')).status).toBe(200);
      expect((await readOrders(pair.orders)).map((order) => order.assignedRiderId)).toEqual([
        pair.rider.id,
        other.id,
      ]);
    });

    it('17 the expiry loop of the worker ends an ignored second offer on time', async () => {
      const actors = await seed();
      const rider = actors.riders[0]!;
      const ids = await insertOrders(actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ]);
      await pingRiders(redis, [rider.id], actors.near);
      const loop = startOfferExpiryLoop({
        prisma,
        redis,
        env: { ...env, OFFER_EXPIRY_POLL_MS: 50 },
      });
      try {
        await dispatch(ids[0]!, { env: { OFFER_TTL_SECONDS: 2 } });
        loop.wake();
        // The loop has read both offers as pending before one of them is accepted.
        await sleep(400);
        const [first, second] = await offersOf(ids);
        expect((await postOffer(api.app, rider, first!.id, 'accept')).status).toBe(200);
        const cleared = await waitFor(
          'the second offer to expire',
          async () => {
            const [offer] = await offersOf([second!.orderId]);
            return offer!.status === 'EXPIRED' && offer!;
          },
          5000,
        );
        expect(cleared.reservationReleasedAt).not.toBeNull();
        expect(Date.now() - second!.expiresAt.getTime()).toBeLessThan(1000);
        expect(Date.now()).toBeGreaterThanOrEqual(second!.expiresAt.getTime());
        expect((await readOrders([first!.orderId]))[0]!.assignedRiderId).toBe(rider.id);
        expect(await loadOf(rider.id)).toBe(1);
      } finally {
        await loop.stop();
      }
    });

    it('17 leaves a batch alone that an older API accepted offer by offer', async () => {
      const pair = await offerPair();
      // What the version before batching writes: it knows neither batches nor confirmations.
      await prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { status: 'ACCEPTED', acceptedAt: new Date() },
      });
      await prisma.order.updateMany({
        where: { id: { in: pair.orders } },
        data: { assignedRiderId: pair.rider.id, dispatchStatus: 'ASSIGNED' },
      });
      expect(await listOffers(pair.rider)).toEqual([]);
      expect((await postOffer(api.app, pair.rider, pair.offers[0], 'reject')).status).toBe(409);
      expect((await postOffer(api.app, pair.rider, pair.offers[1], 'accept')).status).toBe(200);
      expect(await listOffers(pair.rider)).toEqual([]);
      await prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { expiresAt: new Date(Date.now() - 1000) },
      });
      expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(0);
      for (const order of await readOrders(pair.orders)) {
        expect(order).toMatchObject({ assignedRiderId: pair.rider.id, dispatchStatus: 'ASSIGNED' });
      }
      expect(await loadOf(pair.rider.id)).toBe(2);
    });

    /** What an API without batching writes when a rider accepts: one offer, and only `accepted_at`. */
    const acceptOnOldApi = async (pair: Pair, index: 0 | 1): Promise<void> => {
      await prisma.offer.update({
        where: { id: pair.offers[index] },
        data: { status: 'ACCEPTED', acceptedAt: new Date() },
      });
      await prisma.order.update({
        where: { id: pair.orders[index] },
        data: { assignedRiderId: pair.rider.id, dispatchStatus: 'ASSIGNED' },
      });
    };
    const passDeadline = (pair: Pair) =>
      prisma.offer.updateMany({
        where: { orderId: { in: pair.orders } },
        data: { expiresAt: new Date(Date.now() - 1000) },
      });

    it.each([0, 1] as const)(
      '19 never takes back offer %i, accepted through an older API before the other one',
      async (old) => {
        const pair = await offerPair();
        const other = old === 0 ? 1 : 0;
        await acceptOnOldApi(pair, old);
        expect((await listOffers(pair.rider)).map((offer) => offer.offer_id)).toEqual([
          pair.offers[other],
        ]);
        expect((await postOffer(api.app, pair.rider, pair.offers[other], 'accept')).status).toBe(
          200,
        );
        expect(await listOffers(pair.rider)).toEqual([]);
        expect((await postOffer(api.app, pair.rider, pair.offers[old], 'reject')).status).toBe(409);
        await passDeadline(pair);
        expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(0);
        for (const order of await readOrders(pair.orders)) {
          expect(order).toMatchObject({
            assignedRiderId: pair.rider.id,
            dispatchStatus: 'ASSIGNED',
          });
        }
        expect(await loadOf(pair.rider.id)).toBe(2);
      },
    );

    it('19 an offer accepted through an older API survives the timeout of the other one', async () => {
      const pair = await offerPair();
      await acceptOnOldApi(pair, 0);
      await passDeadline(pair);
      await expireDueOffers({ prisma, redis, env });
      const [kept, given] = await readOrders(pair.orders);
      expect(kept).toMatchObject({ assignedRiderId: pair.rider.id, dispatchStatus: 'ASSIGNED' });
      expect(given).toMatchObject({ assignedRiderId: null, dispatchStatus: 'QUEUED' });
      expect(await loadOf(pair.rider.id)).toBe(1);
    });

    it('20 refuses to accept or pick up the second order after its deadline', async () => {
      const pair = await offerPair(2);
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      await passDeadline(pair);
      // The expiry worker has not run yet.
      expect(await listOffers(pair.rider)).toEqual([]);
      const late = await postOffer(api.app, pair.rider, pair.offers[1], 'accept');
      expect(late.status).toBe(409);
      expect(late.body.error.code).toBe('OFFER_NOT_AVAILABLE');
      const pickup = await postStatus(api.app, pair.rider, pair.orders[1], 'PICKED_UP');
      expect(pickup.status).toBe(403);
      // The first one has its answer, so the deadline no longer matters to it.
      expect((await postOffer(api.app, pair.rider, pair.offers[0], 'accept')).status).toBe(200);
      expect((await postStatus(api.app, pair.rider, pair.orders[0], 'PICKED_UP')).status).toBe(200);

      await expireDueOffers({ prisma, redis, env });
      const [kept, given] = await readOrders(pair.orders);
      expect(kept).toMatchObject({ status: 'PICKED_UP', assignedRiderId: pair.rider.id });
      expect(given).toMatchObject({
        status: 'READY',
        assignedRiderId: null,
        dispatchStatus: 'QUEUED',
        dispatchAttemptCount: 0,
      });
      expect(await loadOf(pair.rider.id)).toBe(1);
      await dispatch(pair.orders[1]);
      const next = (await offersOf([pair.orders[1]])).at(-1)!;
      expect(next).toMatchObject({ status: 'PENDING', batchId: null });
      expect(next.riderId).not.toBe(pair.rider.id);
    });

    it('20 a pickup does not replace the answer to the second offer', async () => {
      const pair = await offerPair();
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      expect((await postStatus(api.app, pair.rider, pair.orders[1], 'PICKED_UP')).status).toBe(403);
      expect((await postOffer(api.app, pair.rider, pair.offers[1], 'accept')).status).toBe(200);
      expect((await postStatus(api.app, pair.rider, pair.orders[1], 'PICKED_UP')).status).toBe(200);
      await passDeadline(pair);
      expect((await expireDueOffers({ prisma, redis, env })).cleared).toBe(0);
      expect((await postStatus(api.app, pair.rider, pair.orders[1], 'DELIVERED')).status).toBe(200);
    });

    it('21 takes both accepted orders from an offline rider', async () => {
      const pair = await offerPair();
      for (const id of pair.offers) {
        await postOffer(api.app, pair.rider, id, 'accept');
      }
      await goOffline(pair.rider);
      await expireDueOffers({ prisma, redis, env });
      await expectReleased(pair, 'CANCELLED');
    });

    it('refuses answers of another rider', async () => {
      const pair = await offerPair();
      const stranger = (await seed()).riders[0]!;
      for (const action of ['accept', 'reject'] as const) {
        expect((await postOffer(api.app, stranger, pair.offers[0], action)).status).toBe(409);
      }
      expect((await offersOf(pair.orders)).map((offer) => offer.status)).toEqual([
        'PENDING',
        'PENDING',
      ]);
    });
  });

  describe('after the offer', () => {
    it('12 cancelling one order of a pending batch leaves the other a normal offer', async () => {
      const pair = await offerPair();
      expect(await cancel(pair.actors, pair.orders[0])).toBe(200);
      expect(await loadOf(pair.rider.id)).toBe(1);
      expect(await listOffers(pair.rider)).toEqual([
        { offer_id: pair.offers[1], order_id: pair.orders[1] },
      ]);
      expect((await postOffer(api.app, pair.rider, pair.offers[0], 'accept')).status).toBe(409);
      expect((await postOffer(api.app, pair.rider, pair.offers[1], 'accept')).status).toBe(200);
      const [gone, kept] = await readOrders(pair.orders);
      expect(gone).toMatchObject({ status: 'CANCELLED', assignedRiderId: null });
      expect(kept).toMatchObject({ status: 'READY', assignedRiderId: pair.rider.id });
    });

    it('12 cancelling one order of an accepted batch keeps the other, also when picked up', async () => {
      for (const pickUpFirst of [false, true]) {
        const pair = await offerPair();
        for (const id of pair.offers) {
          await postOffer(api.app, pair.rider, id, 'accept');
        }
        if (pickUpFirst) {
          await postStatus(api.app, pair.rider, pair.orders[0], 'PICKED_UP');
          expect(await cancel(pair.actors, pair.orders[0])).toBe(409);
        }
        expect(await cancel(pair.actors, pair.orders[1])).toBe(200);
        expect(await loadOf(pair.rider.id)).toBe(1);
        expect(await listOffers(pair.rider)).toEqual([]);
        if (!pickUpFirst) {
          await postStatus(api.app, pair.rider, pair.orders[0], 'PICKED_UP');
        }
        expect((await postStatus(api.app, pair.rider, pair.orders[0], 'DELIVERED')).status).toBe(
          200,
        );
        expect(await loadOf(pair.rider.id)).toBe(0);
        expect((await readOrders(pair.orders)).map((order) => order.status)).toEqual([
          'DELIVERED',
          'CANCELLED',
        ]);
      }
    });

    it('13 both orders are picked up and delivered in any sequence', async () => {
      const sequences: Array<Array<[0 | 1, 'PICKED_UP' | 'DELIVERED']>> = [
        [
          [0, 'PICKED_UP'],
          [1, 'PICKED_UP'],
          [0, 'DELIVERED'],
          [1, 'DELIVERED'],
        ],
        [
          [1, 'PICKED_UP'],
          [1, 'DELIVERED'],
          [0, 'PICKED_UP'],
          [0, 'DELIVERED'],
        ],
      ];
      for (const sequence of sequences) {
        const pair = await offerPair();
        for (const id of pair.offers) {
          await postOffer(api.app, pair.rider, id, 'accept');
        }
        expect((await postStatus(api.app, pair.rider, pair.orders[0], 'DELIVERED')).status).toBe(
          409,
        );
        let left = 2;
        for (const [index, status] of sequence) {
          expect((await postStatus(api.app, pair.rider, pair.orders[index], status)).status).toBe(
            200,
          );
          left -= status === 'DELIVERED' ? 1 : 0;
          expect(await loadOf(pair.rider.id)).toBe(left);
        }
        expect((await offersOf(pair.orders)).map((offer) => offer.status)).toEqual([
          'COMPLETED',
          'COMPLETED',
        ]);
      }
    });

    it('14 a customer can neither read nor track the other order of the batch', async () => {
      const pair = await offerPair();
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      const [customerA, customerB] = pair.actors.customers as [Actor, Actor];
      for (const path of ['', '/track']) {
        const foreign = await request(api.app)
          .get(`/api/orders/${pair.orders[1]}${path}`)
          .set('Authorization', `Bearer ${customerA.token}`);
        expect(foreign.status).toBe(403);
      }
      const own = await request(api.app)
        .get(`/api/orders/${pair.orders[1]}`)
        .set('Authorization', `Bearer ${customerB.token}`);
      expect(own.status).toBe(200);
      expect(JSON.stringify(own.body)).not.toContain(pair.orders[0]);
      expect(JSON.stringify(own.body)).not.toContain('batch');
    });

    it('18 each order has its own stream, closed by its own end', async () => {
      const pair = await offerPair();
      const [first, second] = await follow(pair);
      const sawRider = (client: TrackingClient): Promise<unknown> =>
        client.waitForEvent('the rider', (event) => event.data.assigned_rider_id === pair.rider.id);
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      await sawRider(first);
      await sleep(200);
      expect(second.events.some((event) => event.data.assigned_rider_id)).toBe(false);
      await postOffer(api.app, pair.rider, pair.offers[1], 'accept');
      await sawRider(second);
      for (const status of ['PICKED_UP', 'DELIVERED']) {
        await postStatus(api.app, pair.rider, pair.orders[0], status);
      }
      await first.waitForEnd();
      await sleep(300);
      expect(second.ended()).toBe(false);
      for (const status of ['PICKED_UP', 'DELIVERED']) {
        await postStatus(api.app, pair.rider, pair.orders[1], status);
      }
      await second.waitForEnd();
      [first, second].forEach((client, index) => {
        expect(client.events.every((event) => event.data.order_id === pair.orders[index])).toBe(
          true,
        );
        expect(client.ofType('status').at(-1)!.data.status).toBe('DELIVERED');
      });
    });

    /** Streams of both customers. No Kafka relay runs in this file, so only hints reach them. */
    async function follow(pair: Pair): Promise<[TrackingClient, TrackingClient]> {
      const opened = await Promise.all(
        pair.orders.map(async (orderId, index) => {
          const client = await openStream(api.url, orderId, pair.actors.customers[index]!.token);
          clients.push(client);
          await client.waitForEvent('the snapshot', (event) => event.event === 'snapshot');
          return client;
        }),
      );
      return opened as [TrackingClient, TrackingClient];
    }

    it('18 a customer follows the rider only once the own order is accepted', async () => {
      const pair = await offerPair();
      const [accepted, waiting] = await follow(pair);
      await postOffer(api.app, pair.rider, pair.offers[0], 'accept');
      await accepted.waitForEvent(
        'the rider',
        (event) => event.data.assigned_rider_id === pair.rider.id,
      );
      expect((await postPing(api.app, pair.rider, pair.actors.near, 1000)).status).toBe(200);
      await accepted.waitForEvent('a location', (event) => event.event === 'location');
      expect((await postOffer(api.app, pair.rider, pair.offers[1], 'reject')).status).toBe(200);
      const later = { lat: pair.actors.near.lat + 0.01, lng: pair.actors.near.lng };
      const before = accepted.ofType('location').length;
      expect((await postPing(api.app, pair.rider, later, 1001)).status).toBe(200);
      await waitFor(
        'the next location of the accepted order',
        async () => accepted.ofType('location').length > before,
        3000,
      );
      await sleep(200);
      expect(waiting.ofType('location')).toEqual([]);
      expect(waiting.events.some((event) => event.data.assigned_rider_id)).toBe(false);
    });

    it('18 rejecting one offer announces only its order without Kafka', async () => {
      const pair = await offerPair();
      const channel = redis.duplicate();
      const hinted: string[] = [];
      try {
        await sleep(100);
        await channel.subscribe(TRACKING_EVENTS_CHANNEL);
        channel.on('message', (_name: string, message: string) => {
          const hint = JSON.parse(message) as { type: string; order_id: string };
          if (hint.type === 'changed' && pair.orders.includes(hint.order_id)) {
            hinted.push(hint.order_id);
          }
        });
        await postOffer(api.app, pair.rider, pair.offers[1], 'reject');
        await waitFor('the hint', async () => hinted.length > 0, 3000);
        // Rejecting again changes nothing, so it announces nothing.
        await postOffer(api.app, pair.rider, pair.offers[1], 'reject');
        await sleep(200);
        expect(hinted).toEqual([pair.orders[1]]);
      } finally {
        channel.disconnect();
      }
    });

    it('18 a partner with a delayed retry gets no second chain of retries', async () => {
      const actors = await seed();
      const [a, partner] = (await insertOrders(actors, [
        { delivery: { north: 3 } },
        { delivery: { north: 3 } },
      ])) as [string, string];
      await dispatch(partner);
      const delayed = (await requestsOf(partner)).at(-1)!;
      const retryOf = (event: { payload: unknown }): string =>
        (event.payload as { payload: { retry_at: string } }).payload.retry_at;
      expect((await readOrders([partner]))[0]!.nextDispatchAt!.toISOString()).toBe(
        retryOf(delayed),
      );

      const rider = actors.riders[0]!;
      await pingRiders(redis, [rider.id], actors.near);
      await dispatch(a);
      const batch = await offersOf([a, partner]);
      expect(batch).toHaveLength(2);
      const declined = batch.find((offer) => offer.orderId === partner)!;
      await postOffer(api.app, rider, declined.id, 'reject');

      const before = (await readOrders([partner]))[0]!;
      await dispatch(partner, { retryAt: retryOf(delayed) });
      expect((await readOrders([partner]))[0]).toEqual(before);
      expect(await requestsOf(partner)).toHaveLength(2);

      // The request of the rejection goes on, and its own retry is accepted.
      await dispatch(partner);
      const third = (await requestsOf(partner)).at(-1)!;
      await dispatch(partner, { retryAt: retryOf(delayed) });
      expect(await requestsOf(partner)).toHaveLength(3);
      await dispatch(partner, { retryAt: retryOf(third) });
      expect(await requestsOf(partner)).toHaveLength(4);
      expect((await readOrders([partner]))[0]!.dispatchAttemptCount).toBe(3);
    });

    it('18 an order is batched at most once per round', async () => {
      const pair = await offerPair(4);
      for (const id of pair.offers) {
        await postOffer(api.app, pair.rider, id, 'reject');
      }
      const [fresh] = (await insertOrders(pair.actors, [{ delivery: { north: 3 } }])) as [string];
      await dispatch(pair.orders[0]);
      await dispatch(fresh);
      await dispatch(pair.orders[1]);
      const later = (await offersOf([...pair.orders, fresh])).filter(
        (offer) => !pair.offers.includes(offer.id),
      );
      expect(later).toHaveLength(3);
      expect(later.map((offer) => offer.batchId)).toEqual([null, null, null]);
    });
  });
});
