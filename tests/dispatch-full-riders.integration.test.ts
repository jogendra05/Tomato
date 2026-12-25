import { randomUUID } from 'node:crypto';
import { type PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { startKafkaConsumer } from '../src/infrastructure/kafka/consumer.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';
import { startDispatchConsumer } from '../src/workers/dispatch.worker.js';
import {
  createCountingPrisma,
  domainEvent,
  expectLoadsIntact,
  holdOrderLock,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  readDeadlocks,
  sleep,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  seedActors,
  startLatencyProxy,
  waitFor,
  type LatencyProxy,
  type SeededActors,
} from './helpers/integration.js';

const ROUND_TRIP_MS = 20;
const STEP = 0.0001;

/** G2-01, G2-02, G2-07 and G2-15: dispatch while the riders nearby are full. */
describe('dispatch among full riders', () => {
  let fixture: DispatchFixture;
  let proxy: LatencyProxy;
  let slow: ReturnType<typeof createCountingPrisma>;
  let actors: SeededActors;
  let riderIds: string[];
  let kafka: Kafka;

  beforeAll(async () => {
    fixture = await openDispatchFixture(3);
    proxy = await startLatencyProxy(fixture.databaseUrl, ROUND_TRIP_MS);
    slow = createCountingPrisma(proxy.url);
    actors = await seedActors(createApp({ env: fixture.env, prisma: fixture.prisma }), {
      riders: 150,
      restaurants: 2,
    });
    riderIds = actors.riders.map((rider) => rider.id);
    kafka = new Kafka({ brokers: fixture.env.KAFKA_BROKERS, logLevel: logLevel.NOTHING });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });
  }, 60_000);

  afterAll(async () => {
    await disconnectKafkaProducer();
    await slow?.prisma.$disconnect();
    await proxy?.close();
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    const { prisma, redis } = fixture;
    await prisma.offer.deleteMany();
    await prisma.orderEvent.deleteMany();
    await prisma.outboxEvent.deleteMany();
    await prisma.order.deleteMany();
    await prisma.rider.updateMany({ data: { capacity: 1, activeLoad: 0 } });
    await redis.flushdb();
  });

  async function fill(ids: string[]): Promise<void> {
    await fixture.prisma.rider.updateMany({
      where: { userId: { in: ids } },
      data: { activeLoad: 1 },
    });
  }

  async function dispatch(orderId: string, prisma = fixture.prisma, redis = fixture.redis) {
    await handleDispatchRequested({ prisma, redis, env: fixture.env, orderId });
  }

  async function moveRestaurant(index: number, lat: number, lng: number): Promise<void> {
    await fixture.prisma.restaurant.update({
      where: { userId: actors.restaurants[index]!.id },
      data: { lat, lng },
    });
  }

  it.each([50, 100, 150])(
    'stores one durable retry in a few statements when %i nearby riders are full',
    async (count) => {
      const nearby = riderIds.slice(0, count);
      await fill(nearby);
      await pingRiders(fixture.redis, nearby, actors.near, (index) => index * STEP);
      const [orderId] = await insertReadyOrders(fixture.prisma, actors, 1);
      await slow.prisma.$queryRaw`SELECT 1`;

      slow.reset();
      const started = Date.now();
      await dispatch(orderId!, slow.prisma);

      // The old code used two statements per full rider.
      expect(slow.statements()).toBeLessThanOrEqual(12);
      expect(Date.now() - started).toBeLessThan(1500);
      const order = await fixture.prisma.order.findUniqueOrThrow({ where: { id: orderId } });
      expect(order).toMatchObject({ dispatchStatus: 'WAITING_FOR_RIDER', dispatchAttemptCount: 1 });
      const retries = await fixture.prisma.outboxEvent.findMany({
        where: { aggregateId: orderId },
      });
      expect(retries).toHaveLength(1);
      expect(retries[0]).toMatchObject({ eventType: 'dispatch.requested', publishedAt: null });
      expect(retries[0]!.availableAt.getTime()).toBeGreaterThan(started + 4000);
      expect(await fixture.prisma.offer.count()).toBe(0);
    },
  );

  it('offers to the nearest free rider behind 148 full ones', async () => {
    await fill(riderIds.slice(0, 148));
    await pingRiders(fixture.redis, riderIds, actors.near, (index) => index * STEP);
    const [orderId] = await insertReadyOrders(fixture.prisma, actors, 1);
    slow.reset();
    await dispatch(orderId!, slow.prisma);
    expect(slow.statements()).toBeLessThanOrEqual(12);
    const offers = await fixture.prisma.offer.findMany();
    expect(offers).toHaveLength(1);
    expect(offers[0]).toMatchObject({ orderId, riderId: riderIds[148], status: 'PENDING' });
    const loads = await fixture.prisma.rider.findMany({
      where: { userId: { in: riderIds.slice(148) } },
      select: { userId: true, activeLoad: true },
    });
    expect(new Map(loads.map((rider) => [rider.userId, rider.activeLoad]))).toEqual(
      new Map([
        [riderIds[148], 1],
        [riderIds[149], 0],
      ]),
    );
  });

  it('fills every slot and never more when 40 orders compete for 20', async () => {
    const riders = riderIds.slice(0, 10);
    await fixture.prisma.rider.updateMany({ data: { capacity: 2 } });
    await pingRiders(fixture.redis, riders, actors.near, (index) => index * STEP);
    const orders = await insertReadyOrders(fixture.prisma, actors, 40);
    let waiting = orders;
    for (let round = 0; round < 20 && (await fixture.prisma.offer.count()) < 20; round += 1) {
      await Promise.all(waiting.map((orderId) => dispatch(orderId)));
      const offered = await fixture.prisma.offer.findMany({ select: { orderId: true } });
      waiting = orders.filter((orderId) => !offered.some((offer) => offer.orderId === orderId));
    }
    expect(await fixture.prisma.offer.count()).toBe(20);
    await expectLoadsIntact(fixture.prisma);
    const retries = await fixture.prisma.outboxEvent.findMany({
      where: { eventType: 'dispatch.requested' },
      select: { aggregateId: true },
    });
    const queued = new Set(retries.map((retry) => retry.aggregateId));
    expect(waiting.filter((orderId) => !queued.has(orderId))).toEqual([]);
  }, 30_000);

  it('does not deadlock when two dispatchers meet the same riders in opposite order', async () => {
    const { lat, lng } = actors.near;
    const riders = riderIds.slice(0, 30);
    await moveRestaurant(0, lat, lng);
    await moveRestaurant(1, lat, lng + 30 * STEP);
    await pingRiders(fixture.redis, riders, actors.near, (index) => index * STEP);
    const others = [createCountingPrisma(proxy.url, 1), createCountingPrisma(proxy.url, 1)];
    const before = await readDeadlocks(fixture.prisma);
    try {
      for (let round = 0; round < 15; round += 1) {
        // Odd rounds leave two riders free in the middle, so both sides also want the same rows.
        await fixture.prisma.offer.deleteMany();
        await fixture.prisma.rider.updateMany({ data: { activeLoad: 0 } });
        await fill(round % 2 ? riders.filter((_, index) => index !== 14 && index !== 15) : riders);
        const [left] = await insertReadyOrders(fixture.prisma, actors, 1, 0);
        const [right] = await insertReadyOrders(fixture.prisma, actors, 1, 1);
        await Promise.all([
          dispatch(left!, others[0]!.prisma),
          dispatch(right!, others[1]!.prisma),
        ]);
        expect(await fixture.prisma.offer.count()).toBe(round % 2 ? 2 : 0);
      }
      expect(await readDeadlocks(fixture.prisma)).toBe(before);
    } finally {
      await Promise.all(others.map((client) => client.prisma.$disconnect()));
      await moveRestaurant(1, lat, lng);
    }
  }, 60_000);

  it('does not count Redis failures as dispatch attempts', async () => {
    const [orderId] = await insertReadyOrders(fixture.prisma, actors, 1);
    const down = new Redis('redis://127.0.0.1:1', { lazyConnect: true, retryStrategy: () => null });
    down.on('error', () => undefined);
    for (
      let failure = 0;
      failure < fixture.env.DISPATCH_RETRY_DELAYS_SECONDS.length + 1;
      failure += 1
    ) {
      await dispatch(orderId!, fixture.prisma, down);
    }
    const read = () => fixture.prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    expect(await read()).toMatchObject({ dispatchAttemptCount: 0, dispatchRound: 0 });

    // The first real search finds nobody. That is attempt one, not the last of a series.
    await dispatch(orderId!);
    const order = await read();
    expect(order).toMatchObject({ dispatchAttemptCount: 1, dispatchRound: 0 });
    expect(order.nextDispatchAt!.getTime() - Date.now()).toBeLessThan(10_000);
  });

  describe('with the real consumer', () => {
    async function send(messages: Array<{ orderId: string; partition: number }>): Promise<void> {
      const producer = kafka.producer({ allowAutoTopicCreation: false });
      await producer.connect();
      await producer.send({
        topic: DOMAIN_EVENTS_TOPIC,
        messages: messages.map(({ orderId, partition }) => ({
          key: orderId,
          value: domainEvent(orderId),
          partition,
        })),
      });
      await producer.disconnect();
    }

    async function withConsumer(prisma: PrismaClient, run: () => Promise<void>): Promise<void> {
      const { redis, env } = fixture;
      const consumer = await startDispatchConsumer({ prisma, redis, kafka, env });
      try {
        await run();
      } finally {
        await consumer.stop();
      }
    }

    it('serves another area while 12 orders wait where every rider is full', async () => {
      const full = riderIds.slice(0, 120);
      const free = riderIds.slice(120, 132);
      const elsewhere = { lat: actors.near.lat + 1, lng: actors.near.lng };
      await moveRestaurant(1, elsewhere.lat, elsewhere.lng);
      await fill(full);
      await pingRiders(fixture.redis, full, actors.near, (index) => index * STEP);
      await pingRiders(fixture.redis, free, elsewhere, (index) => index * STEP);
      const stuck = await insertReadyOrders(fixture.prisma, actors, 12, 0);
      const served = await insertReadyOrders(fixture.prisma, actors, 12, 1);

      await withConsumer(slow.prisma, async () => {
        await send(
          stuck.flatMap((orderId, index) => [
            { orderId, partition: index % 3 },
            { orderId: served[index]!, partition: index % 3 },
          ]),
        );
        await waitFor(
          'the other area to be served',
          async () =>
            (await fixture.prisma.offer.count({ where: { orderId: { in: served } } })) === 12,
          15_000,
        );
        await waitFor(
          'a stored retry for each order without a free rider',
          async () =>
            (await fixture.prisma.outboxEvent.count({
              where: { aggregateId: { in: stuck }, eventType: 'dispatch.requested' },
            })) === 12,
          15_000,
        );
      });
      await moveRestaurant(1, actors.near.lat, actors.near.lng);
    }, 120_000);

    it('dispatches the order of one partition while that of another waits for a lock', async () => {
      await pingRiders(fixture.redis, riderIds.slice(0, 4), actors.near);
      const [blocked, other] = await insertReadyOrders(fixture.prisma, actors, 2);
      const offerFor = (orderId: string) =>
        fixture.prisma.offer.findFirst({ where: { orderId } }).then((offer) => offer ?? undefined);
      // Sent before the consumer starts, because KafkaJS runs only the partitions of one fetch
      // side by side. A message that arrives later waits for the whole fetch.
      await send([
        { orderId: blocked!, partition: 0 },
        { orderId: other!, partition: 1 },
      ]);
      const lock = await holdOrderLock(fixture.prisma, blocked!);
      try {
        await withConsumer(slow.prisma, async () => {
          await waitFor('the other order to be offered', () => offerFor(other!), 15_000);
          expect(await offerFor(blocked!)).toBeUndefined();
          await lock.release();
          await waitFor('the blocked order to be offered', () => offerFor(blocked!));
        });
      } finally {
        await lock.release();
      }
      await expectLoadsIntact(fixture.prisma);
    }, 90_000);
  });

  it('handles two partitions at once but each partition strictly in order', async () => {
    const topic = `tomato-test-${randomUUID()}`;
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({ waitForLeaders: true, topics: [{ topic, numPartitions: 3 }] });
    const producer = kafka.producer();
    await producer.connect();
    await producer.send({
      topic,
      messages: Array.from({ length: 30 }, (_, index) => ({
        value: `${index % 3}:${Math.floor(index / 3)}`,
        partition: index % 3,
      })),
    });
    await producer.disconnect();

    const log: string[] = [];
    let running = 0;
    let peak = 0;
    const consumer = await startKafkaConsumer({
      kafka,
      groupId: topic,
      topic,
      concurrency: 2,
      onMessage: async (value) => {
        running += 1;
        peak = Math.max(peak, running);
        log.push(`start ${value}`);
        await sleep(30);
        log.push(`end ${value}`);
        running -= 1;
      },
    });
    try {
      await waitFor('all messages', async () => log.length === 60);
      expect(peak).toBe(2);
      for (const partition of [0, 1, 2]) {
        expect(log.filter((entry) => entry.includes(` ${partition}:`))).toEqual(
          Array.from({ length: 10 }, (_, index) => [
            `start ${partition}:${index}`,
            `end ${partition}:${index}`,
          ]).flat(),
        );
      }
    } finally {
      await consumer.stop();
      await admin.deleteTopics({ topics: [topic] });
      await admin.disconnect();
    }
  }, 60_000);
});
