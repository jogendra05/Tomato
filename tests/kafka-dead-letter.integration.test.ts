import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type Admin, type Consumer, type KafkaMessage } from 'kafkajs';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { startKafkaConsumer } from '../src/infrastructure/kafka/consumer.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import { parseDomainEvent } from '../src/shared/kafka/domain-event.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';
import { DISPATCH_CONSUMER_NAME, startDispatchConsumer } from '../src/workers/dispatch.worker.js';
import {
  captureLogs,
  domainEvent,
  insertReadyOrders,
  openDispatchFixture,
  pingRiders,
  sleep,
  type DispatchFixture,
  type LogRecord,
} from './helpers/dispatch.js';
import { seedActors, waitFor } from './helpers/integration.js';

/** G2-17: messages that can never be handled, and dependencies that are down for a while. */
describe('consumer failures', () => {
  let kafka: Kafka;
  let admin: Admin;
  let deadLetters: Consumer;
  let logs: ReturnType<typeof captureLogs>;
  let topic: string;
  const dead: KafkaMessage[] = [];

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
    deadLetters = kafka.consumer({ groupId: `dead-letters-${randomUUID()}` });
    await deadLetters.connect();
    await deadLetters.subscribe({ topic: DOMAIN_EVENTS_DLQ_TOPIC, fromBeginning: true });
    await deadLetters.run({
      eachMessage: async ({ message }) => {
        dead.push(message);
      },
    });
  }, 60_000);

  afterAll(async () => {
    await deadLetters?.disconnect();
    await admin?.disconnect();
    await disconnectKafkaProducer();
  }, 30_000);

  beforeEach(async () => {
    topic = `tomato-test-${randomUUID()}`;
    await admin.createTopics({ waitForLeaders: true, topics: [{ topic, numPartitions: 1 }] });
    logs = captureLogs();
    return async () => {
      logs.restore();
      await admin.deleteTopics({ topics: [topic] });
    };
  });

  async function send(values: string[], target = topic, partition = 0): Promise<number> {
    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    const [result] = await producer.send({
      topic: target,
      messages: values.map((value) => ({ key: 'some-key', value, partition })),
    });
    await producer.disconnect();
    return Number(result!.baseOffset);
  }

  const committed = async (): Promise<string> =>
    (await admin.fetchOffsets({ groupId: topic, topics: [topic] }))[0]!.partitions[0]!.offset;
  const headersOf = (message: KafkaMessage): Record<string, string> =>
    Object.fromEntries(
      Object.entries(message.headers ?? {}).map(([name, value]) => [name, String(value)]),
    );
  const deadWith = (text: string) =>
    waitFor(`the dead letter ${text}`, async () =>
      dead.find((message) => message.value?.toString().includes(text)),
    );
  const loggedAs = (message: string): LogRecord[] =>
    logs.records.filter((record) => record.msg === message);

  it('moves malformed and always failing messages aside, and handles the ones after them', async () => {
    const broken = `{"event_id":"${randomUUID()}",`;
    const incomplete = JSON.stringify({ event_id: randomUUID(), correlation_id: 'trace-7' });
    const poisonOrder = randomUUID();
    const correlationId = randomUUID();
    const poison = domainEvent(poisonOrder, 'dispatch.requested', { correlationId });
    const good = randomUUID();
    await send([broken, incomplete, poison, domainEvent(good)]);

    let poisonCalls = 0;
    const handled: string[] = [];
    const consumer = await startKafkaConsumer({
      kafka,
      groupId: topic,
      topic,
      onMessage: async (value) => {
        const { orderId } = parseDomainEvent(value);
        if (orderId === poisonOrder) {
          poisonCalls += 1;
          throw new TypeError('cannot handle this order');
        }
        handled.push(orderId);
      },
    });
    try {
      await waitFor('the good message', async () => handled.length > 0);
      expect(handled).toEqual([good]);
      expect(poisonCalls).toBe(3);
      await waitFor('the last commit', async () => (await committed()) === '4');
    } finally {
      await consumer.stop();
    }

    const expected = [
      { value: broken, error: 'InvalidMessageError', correlation: undefined },
      { value: incomplete, error: 'InvalidMessageError', correlation: 'trace-7' },
      { value: poison, error: 'TypeError', correlation: correlationId },
    ];
    const records = loggedAs('Kafka message moved to the dead-letter topic');
    expect(records).toHaveLength(3);
    for (const [offset, entry] of expected.entries()) {
      const message = await deadWith(entry.value);
      expect(message.key?.toString()).toBe('some-key');
      expect(headersOf(message)).toEqual({
        'x-consumer-group': topic,
        'x-original-topic': topic,
        'x-original-partition': '0',
        'x-original-offset': String(offset),
        'x-error': entry.error,
      });
      expect(records[offset]).toMatchObject({
        level: 50,
        topic,
        partition: 0,
        offset: String(offset),
        err: { message: expect.any(String) as string },
      });
      expect(records[offset]!.correlation_id).toBe(entry.correlation);
    }
  }, 60_000);

  it('waits through a dependency outage without committing or giving the message up', async () => {
    const marker = randomUUID();
    await send([domainEvent(marker)]);
    let down = true;
    let calls = 0;
    const start = () =>
      startKafkaConsumer({
        kafka,
        groupId: topic,
        topic,
        onMessage: async () => {
          calls += 1;
          if (down) {
            throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
          }
        },
      });

    let consumer = await start();
    await waitFor('more failures than a bad message may have', async () => calls >= 4, 30_000);
    expect(await committed()).toBe('-1');
    const [record] = loggedAs('Kafka message waits for an unavailable dependency');
    expect(record).toMatchObject({ topic, partition: 0, offset: '0' });

    // Stopping during the wait is quick, and the message is delivered again afterwards.
    const stopping = Date.now();
    await consumer.stop();
    expect(Date.now() - stopping).toBeLessThan(5000);
    expect(await committed()).toBe('-1');

    down = false;
    calls = 0;
    consumer = await start();
    try {
      await waitFor('the commit', async () => (await committed()) === '1');
      expect(calls).toBe(1);
    } finally {
      await consumer.stop();
    }
    await sleep(500);
    expect(dead.some((message) => message.value?.toString().includes(marker))).toBe(false);
  }, 90_000);

  describe('dispatch consumer', () => {
    let fixture: DispatchFixture;

    beforeAll(async () => {
      fixture = await openDispatchFixture(11);
    }, 60_000);

    afterAll(async () => {
      await fixture?.close();
    }, 30_000);

    it('dead-letters a malformed event and offers the order behind it', async () => {
      const { prisma, redis, env } = fixture;
      const actors = await seedActors(createApp({ env, prisma, redis }));
      await pingRiders(redis, [actors.riders[0]!.id], actors.near);
      const [orderId] = await insertReadyOrders(prisma, actors, 1);
      const marker = randomUUID();
      const offset = await send(
        [JSON.stringify({ marker }), domainEvent(orderId!)],
        DOMAIN_EVENTS_TOPIC,
        1,
      );
      const consumer = await startDispatchConsumer({ prisma, redis, kafka, env });
      try {
        await waitFor(
          'the order to be offered',
          async () => (await prisma.offer.count({ where: { orderId } })) === 1,
          40_000,
        );
      } finally {
        await consumer.stop();
      }
      expect(headersOf(await deadWith(marker))).toMatchObject({
        'x-consumer-group': DISPATCH_CONSUMER_NAME,
        'x-original-topic': DOMAIN_EVENTS_TOPIC,
        'x-original-partition': '1',
        'x-original-offset': String(offset),
      });
    }, 90_000);
  });
});
