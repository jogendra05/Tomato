import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type Admin } from 'kafkajs';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { startKafkaConsumer } from '../src/infrastructure/kafka/consumer.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import { TRACKING_EVENTS_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import { InvalidMessageError } from '../src/shared/kafka/domain-event.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';
import { startTrackingRelay } from '../src/workers/tracking-relay.worker.js';
import {
  createCountingPrisma,
  domainEvent,
  insertReadyOrders,
  openDispatchFixture,
  sleep,
} from './helpers/dispatch.js';
import { seedActors, waitFor } from './helpers/integration.js';

/** G3-01: handling messages in batches must not lose, reorder or commit any of them too early. */
describe('batches of Kafka messages', () => {
  let kafka: Kafka;
  let admin: Admin;
  let topic: string;

  beforeAll(async () => {
    kafka = new Kafka({
      brokers: process.env.TOMATO_TEST_KAFKA_BROKERS!.split(','),
      logLevel: logLevel.NOTHING,
    });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });
    admin = kafka.admin();
    await admin.connect();
  }, 60_000);

  afterAll(async () => {
    await admin?.disconnect();
    await disconnectKafkaProducer();
  }, 30_000);

  beforeEach(async () => {
    topic = `tomato-test-${randomUUID()}`;
    await admin.createTopics({ waitForLeaders: true, topics: [{ topic, numPartitions: 1 }] });
    return async () => {
      await admin.deleteTopics({ topics: [topic] });
    };
  });

  async function send(values: string[], target = topic): Promise<void> {
    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    await producer.send({
      topic: target,
      messages: values.map((value) => ({ key: 'some-key', value, partition: 0 })),
    });
    await producer.disconnect();
  }

  const numbered = (count: number, from = 0): string[] =>
    Array.from({ length: count }, (_, index) => String(from + index));

  const committed = async (): Promise<string> =>
    (await admin.fetchOffsets({ groupId: topic, topics: [topic] }))[0]!.partitions[0]!.offset;

  const start = (
    onMessages: (values: string[]) => Promise<void>,
    batchSize = 10,
  ): Promise<{ stop: () => Promise<void> }> =>
    startKafkaConsumer({ kafka, groupId: topic, topic, batchSize, onMessages });

  /** Dead letters of this test's topic. */
  async function readDeadLetters(): Promise<Array<{ value: string; error: string }>> {
    const found: Array<{ value: string; error: string }> = [];
    const consumer = kafka.consumer({ groupId: `dead-letters-${randomUUID()}` });
    await consumer.connect();
    await consumer.subscribe({ topic: DOMAIN_EVENTS_DLQ_TOPIC, fromBeginning: true });
    const marker = randomUUID();
    let seenMarker = false;
    await send([marker], DOMAIN_EVENTS_DLQ_TOPIC);
    await consumer.run({
      eachMessage: async ({ message }) => {
        const value = String(message.value);
        seenMarker ||= value === marker;
        if (String(message.headers?.['x-original-topic']) === topic) {
          found.push({ value, error: String(message.headers?.['x-error']) });
        }
      },
    });
    try {
      // Everything was sent to one partition by key, or arrived before this consumer started.
      await waitFor('the end of the dead-letter topic', async () => seenMarker, 30_000);
      await sleep(500);
    } finally {
      await consumer.disconnect();
    }
    return found;
  }

  it('hands over several messages at once, in order, and commits only after success', async () => {
    await send(numbered(25));
    let release = (): void => undefined;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    const batches: string[][] = [];
    const consumer = await start(async (values) => {
      batches.push(values);
      if (batches.length === 2) {
        await released;
      }
    });
    try {
      await waitFor('the second batch', async () => batches.length === 2);
      await sleep(300);
      expect(await committed()).toBe('10');
      release();
      await waitFor('the last commit', async () => (await committed()) === '25');
      expect(batches.flat()).toEqual(numbered(25));
      expect(batches.map((batch) => batch.length)).toEqual([10, 10, 5]);
    } finally {
      release();
      await consumer.stop();
    }
  }, 40_000);

  it('moves only the bad messages of a failed batch aside and handles all others', async () => {
    await send(numbered(20));
    const handled: string[] = [];
    let failuresOfNine = 0;
    const consumer = await start(async (values) => {
      if (values.includes('3')) {
        throw new InvalidMessageError('malformed');
      }
      if (values.includes('9')) {
        failuresOfNine += values.length === 1 ? 1 : 0;
        throw new TypeError('never works');
      }
      handled.push(...values);
    });
    try {
      await waitFor('the last commit', async () => (await committed()) === '20');
    } finally {
      await consumer.stop();
    }
    expect(handled).toEqual(numbered(20).filter((value) => value !== '3' && value !== '9'));
    expect(failuresOfNine).toBe(3);
    expect(await readDeadLetters()).toEqual([
      { value: '3', error: 'InvalidMessageError' },
      { value: '9', error: 'TypeError' },
    ]);
  }, 60_000);

  it('waits through an outage, also in the middle of a split batch, and loses nothing', async () => {
    await send(numbered(12));
    let down = true;
    let calls = 0;
    const handled: string[] = [];
    const run = () =>
      start(async (values) => {
        calls += 1;
        if (values.length > 1 && values.includes('2')) {
          throw new TypeError('one of these is bad');
        }
        if (down && values.includes('5')) {
          throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
        }
        handled.push(...values);
      });

    let consumer = await run();
    await waitFor('the outage', async () => calls >= 8);
    expect(handled).toEqual(numbered(5));
    expect(await committed()).toBe('-1');
    // A stop during the wait gives the whole batch to the next consumer.
    await consumer.stop();
    expect(await committed()).toBe('-1');

    handled.length = 0;
    calls = 0;
    consumer = await run();
    try {
      await waitFor('the outage again', async () => calls >= 8);
      await send(numbered(3, 12));
      down = false;
      await waitFor('the last commit', async () => (await committed()) === '15', 30_000);
      expect(handled).toEqual(numbered(15));
    } finally {
      await consumer.stop();
    }
    expect(await readDeadLetters()).toEqual([]);
  }, 90_000);

  it('publishes the state of many orders with one statement per batch of events', async () => {
    const fixture = await openDispatchFixture(9);
    const counting = createCountingPrisma(fixture.databaseUrl);
    const subscriber = new Redis(fixture.redisUrl);
    try {
      const { prisma, redis, env } = fixture;
      const actors = await seedActors(createApp({ env, prisma, redis }));
      const orderIds = await insertReadyOrders(prisma, actors, 30);
      const published = new Map<string, number>();
      subscriber.on('message', (_channel, text: string) => {
        const { order_id: orderId } = JSON.parse(text) as { order_id?: string };
        if (orderId && orderIds.includes(orderId)) {
          published.set(orderId, (published.get(orderId) ?? 0) + 1);
        }
      });
      await subscriber.subscribe(TRACKING_EVENTS_CHANNEL);
      const relay = await startTrackingRelay({ prisma: counting.prisma, redis, kafka });
      try {
        // The group may still have older events of other tests to skip.
        const first = domainEvent(orderIds[0]!, 'order.ready');
        await send([first], DOMAIN_EVENTS_TOPIC);
        await waitFor('the relay to catch up', async () => published.size === 1, 40_000);
        counting.reset();
        await send(
          Array.from({ length: 300 }, (_, index) =>
            domainEvent(orderIds[index % orderIds.length]!, 'order.ready'),
          ),
          DOMAIN_EVENTS_TOPIC,
        );
        await waitFor('all orders', async () => published.size === orderIds.length);
        await sleep(1000);
        // 300 events took 1,200 statements when each had its own transaction.
        expect(counting.statements()).toBeLessThanOrEqual(10);
        expect([...published.values()].every((count) => count <= 10)).toBe(true);
      } finally {
        await relay.stop();
      }
    } finally {
      subscriber.disconnect();
      await counting.prisma.$disconnect();
      await fixture.close();
    }
  }, 90_000);
});
