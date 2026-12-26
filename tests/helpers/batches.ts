import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import { expect } from 'vitest';
import type { Env } from '../../src/config/env.js';
import { applyLocationUpdate } from '../../src/infrastructure/redis/location-update.js';
import { handleDispatchRequested } from '../../src/modules/dispatch/dispatch.service.js';
import { expectLoadsIntact, openDispatchFixture, type DispatchFixture } from './dispatch.js';
import { seedActors, uniqueNear, type Actor } from './integration.js';
import { startApi, type RunningApi } from './streams.js';

export type Position = { lat: number; lng: number };
/** Two orders whose routes fit, offered to one rider. Entries belong together by index. */
export type Pair = {
  near: Position;
  rider: Actor;
  orders: [string, string];
  offers: [string, string];
};

const KM_PER_DEGREE = 111.195;

/** The point that lies the given kilometres north and east, with a longitude in the usual range. */
export function move(from: Position, northKm: number, eastKm: number): Position {
  const lng = from.lng + eastKm / (KM_PER_DEGREE * Math.cos((from.lat * Math.PI) / 180));
  return {
    lat: from.lat + northKm / KM_PER_DEGREE,
    lng: lng > 180 ? lng - 360 : lng < -180 ? lng + 360 : lng,
  };
}

/** Database, Redis, an API on a real port and short ways to put orders and riders into them. */
export async function openBatchWorld(redisDatabase: number, overrides: NodeJS.ProcessEnv = {}) {
  const fixture: DispatchFixture = await openDispatchFixture(redisDatabase, {
    EVAL_RATE_LIMIT_PER_MINUTE: '100000',
    ...overrides,
  });
  const { prisma, redis, env } = fixture;
  const api: RunningApi = await startApi({ prisma, redis, env });
  const { customers } = await seedActors(api.app, { customers: 2 });
  let sequence = 0;

  const newRiders = async (count: number, capacity = 2): Promise<Actor[]> =>
    (await seedActors(api.app, { riders: count, capacity })).riders;

  const ping = async (riderId: string, position: Position): Promise<void> => {
    sequence += 1;
    await applyLocationUpdate(redis, { riderId, ...position, sequence });
  };

  /** Paid READY orders, each with a restaurant of its own. */
  const insertOrders = async (
    trips: Array<{ pickup: Position; delivery: Position }>,
  ): Promise<string[]> => {
    const { restaurants } = await seedActors(api.app, { restaurants: trips.length });
    const ids = trips.map(() => randomUUID());
    await Promise.all(
      trips.map(({ pickup }, index) =>
        prisma.restaurant.update({ where: { userId: restaurants[index]!.id }, data: pickup }),
      ),
    );
    const readyAt = Date.now() - trips.length;
    await prisma.order.createMany({
      data: trips.map(({ delivery }, index) => ({
        id: ids[index]!,
        customerId: customers[index % 2]!.id,
        restaurantId: restaurants[index]!.id,
        status: 'READY' as const,
        paymentStatus: 'SUCCEEDED' as const,
        dispatchStatus: 'QUEUED' as const,
        totalPaise: 100,
        deliveryLine1: 'Test Road',
        deliveryLat: delivery.lat,
        deliveryLng: delivery.lng,
        // Written in this sequence, so the first one has waited longest.
        readyAt: new Date(readyAt + index),
      })),
    });
    return ids;
  };

  const fittingTrips = (near: Position) => [
    { pickup: near, delivery: move(near, 3, 0) },
    { pickup: near, delivery: move(near, 3, 0.2) },
  ];

  const dispatch = (
    orderId: string,
    options: { env?: Partial<Env>; eventId?: string; retryAt?: string; prisma?: PrismaClient } = {},
  ): Promise<void> =>
    handleDispatchRequested({
      prisma: options.prisma ?? prisma,
      redis,
      env: { ...env, ...options.env },
      orderId,
      eventId: options.eventId ?? randomUUID(),
      retryAt: options.retryAt,
    });

  /** A pending batch for the first of these riders. The others stand a little further away. */
  const offerPair = async (riders: Actor[]): Promise<Pair> => {
    const near = uniqueNear();
    for (const [index, rider] of riders.entries()) {
      await ping(rider.id, move(near, 0, index * 0.1));
    }
    const orders = (await insertOrders(fittingTrips(near))) as [string, string];
    await dispatch(orders[0]);
    const offers = await prisma.offer.findMany({ where: { orderId: { in: orders } } });
    expect(offers.map((offer) => offer.riderId)).toEqual([riders[0]!.id, riders[0]!.id]);
    expect(new Set(offers.map((offer) => offer.batchId)).size).toBe(1);
    const offerOf = (id: string): string => offers.find((offer) => offer.orderId === id)!.id;
    return { near, rider: riders[0]!, orders, offers: [offerOf(orders[0]), offerOf(orders[1])] };
  };

  /**
   * Hands every unpublished dispatch request that is due to the dispatcher, as relay and Kafka
   * would. Returns how many there were.
   */
  const deliverRequests = async (): Promise<number> => {
    const due = await prisma.outboxEvent.findMany({
      where: {
        eventType: 'dispatch.requested',
        publishedAt: null,
        availableAt: { lte: new Date() },
      },
      orderBy: { createdAt: 'asc' },
    });
    for (const event of due) {
      const { payload } = event.payload as { payload: { retry_at?: string } };
      await dispatch(event.aggregateId, { eventId: event.id, retryAt: payload.retry_at });
      await prisma.outboxEvent.update({
        where: { id: event.id },
        data: { publishedAt: new Date() },
      });
    }
    return due.length;
  };

  /** What must hold in the whole database at any moment. */
  const expectConsistent = async (): Promise<void> => {
    await expectLoadsIntact(prisma);
    const misassigned = await prisma.$queryRaw`
      SELECT o.id, o.assigned_rider_id, f.rider_id FROM orders o
      LEFT JOIN offers f ON f.order_id = o.id AND f.status = 'ACCEPTED'
      WHERE o.status IN ('READY', 'PICKED_UP') AND o.assigned_rider_id IS DISTINCT FROM f.rider_id`;
    expect(misassigned).toEqual([]);
    const malformed = await prisma.$queryRaw`
      SELECT batch_id FROM offers WHERE batch_id IS NOT NULL GROUP BY batch_id
      HAVING COUNT(*) <> 2 OR COUNT(DISTINCT rider_id) <> 1 OR COUNT(DISTINCT order_id) <> 2`;
    expect(malformed).toEqual([]);
  };

  /** Nobody takes care of these: no offer, no rider, and no dispatch request still to come. */
  const lostOrders = async (orderIds: readonly string[]): Promise<string[]> =>
    (
      await prisma.$queryRaw<Array<{ id: string }>>`
        SELECT o.id FROM orders o
        WHERE o.id = ANY(${[...orderIds]}::uuid[]) AND o.status = 'READY'
          AND NOT EXISTS (
            SELECT 1 FROM offers f
            WHERE f.order_id = o.id AND f.status IN ('PENDING', 'ACCEPTED')
          )
          AND NOT EXISTS (
            SELECT 1 FROM outbox_events e
            WHERE e.aggregate_id = o.id AND e.event_type = 'dispatch.requested'
              AND e.published_at IS NULL
          )`
    ).map((row) => row.id);

  const statusesOf = async (offers: readonly string[]): Promise<string[]> =>
    await Promise.all(
      offers.map(async (id) => (await prisma.offer.findUniqueOrThrow({ where: { id } })).status),
    );
  const loadOf = async (riderId: string): Promise<number> =>
    (await prisma.rider.findUniqueOrThrow({ where: { userId: riderId } })).activeLoad;
  const readOrder = (id: string) => prisma.order.findUniqueOrThrow({ where: { id } });
  const setDeadline = async (pair: Pair, inMs: number): Promise<void> => {
    await prisma.$executeRaw`
      UPDATE offers SET expires_at = clock_timestamp() + ${inMs}::int * INTERVAL '1 ms'
      WHERE order_id = ANY(${[...pair.orders]}::uuid[])`;
  };

  return {
    fixture,
    prisma,
    redis,
    env,
    api,
    customers,
    newRiders,
    ping,
    insertOrders,
    fittingTrips,
    dispatch,
    offerPair,
    deliverRequests,
    expectConsistent,
    lostOrders,
    statusesOf,
    loadOf,
    readOrder,
    setDeadline,
    close: async (): Promise<void> => {
      await api.close();
      await fixture.close();
    },
  };
}

export type BatchWorld = Awaited<ReturnType<typeof openBatchWorld>>;
