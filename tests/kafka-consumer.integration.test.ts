import { randomUUID } from 'node:crypto';
import { Kafka } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { startKafkaConsumer } from '../src/infrastructure/kafka/consumer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import { DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';

const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = kafkaBrokers ? describe : describe.skip;

describeIntegration('Kafka consumer helper', () => {
  let kafka: Kafka;

  beforeAll(async () => {
    kafka = new Kafka({
      clientId: `m6-consumer-${randomUUID()}`,
      brokers: kafkaBrokers!.split(','),
      connectionTimeout: 5000,
      requestTimeout: 10000,
    });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });
  });

  afterAll(async () => {
    // Topics remain; no shared Redis or database cleanup is required.
  });

  it('lets a new consumer group see a message published before join', async () => {
    const marker = `m6-from-beginning-${randomUUID()}`;
    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    await producer.send({
      topic: DOMAIN_EVENTS_TOPIC,
      messages: [{ key: marker, value: marker }],
    });
    await producer.disconnect();

    let seen = false;
    const consumer = await startKafkaConsumer({
      kafka,
      groupId: `m6-from-beginning-${randomUUID()}`,
      topic: DOMAIN_EVENTS_TOPIC,
      onMessage: async (value) => {
        if (value === marker) {
          seen = true;
        }
      },
    });

    const started = Date.now();
    while (!seen && Date.now() - started < 30_000) {
      await new Promise((resolve) => {
        setTimeout(resolve, 100);
      });
    }
    await consumer.stop();
    expect(seen).toBe(true);
  }, 40_000);
});
