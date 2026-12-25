import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { Kafka } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import {
  claimOutboxBatch,
  markOutboxDeadLettered,
  markOutboxPublished,
  markOutboxRetry,
} from '../src/infrastructure/outbox/claim.js';
import { relayOutboxBatch } from '../src/infrastructure/outbox/relay.js';
import { parseEventEnvelope } from '../src/shared/kafka/event-envelope.js';
import { DOMAIN_EVENTS_DLQ_TOPIC, DOMAIN_EVENTS_TOPIC } from '../src/shared/kafka/topics.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const kafkaBrokers = process.env.TOMATO_TEST_KAFKA_BROKERS;
const describeIntegration = databaseUrl && kafkaBrokers ? describe : describe.skip;

type InsertedEvent = {
  id: string;
  aggregateId: string;
};

describeIntegration('outbox relay integration', () => {
  let prisma: PrismaClient;
  let kafka: Kafka;
  const insertedIds: string[] = [];

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    kafka = new Kafka({
      clientId: `m5-test-${randomUUID()}`,
      brokers: kafkaBrokers!.split(','),
      connectionTimeout: 5000,
      requestTimeout: 10000,
    });
    await prisma.$connect();
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });
  });

  afterAll(async () => {
    if (insertedIds.length > 0) {
      await prisma.outboxEvent.updateMany({
        where: {
          id: { in: insertedIds },
          publishedAt: null,
          deadLetteredAt: null,
        },
        data: { availableAt: new Date('2099-01-01T00:00:00.000Z') },
      });
    }
    await disconnectKafkaProducer();
    await prisma.$disconnect();
  });

  async function insertEvent(eventType = 'order.created'): Promise<InsertedEvent> {
    const id = randomUUID();
    const aggregateId = randomUUID();
    await prisma.outboxEvent.create({
      data: {
        id,
        aggregateId,
        eventType,
        payload: {
          event_id: id,
          event_type: eventType,
          schema_version: 1,
          occurred_at: new Date().toISOString(),
          aggregate_id: aggregateId,
          correlation_id: id,
          causation_id: id,
          payload: { order_id: aggregateId },
        },
        availableAt: new Date(0),
      },
    });
    insertedIds.push(id);
    return { id, aggregateId };
  }

  async function relayOnce(options?: {
    kafkaClient?: Kafka;
    maxAttempts?: number;
    hooks?: { afterPublishBeforeMark?: (event: { id: string }) => Promise<void> };
  }) {
    return await relayOutboxBatch({
      prisma,
      kafka: options?.kafkaClient ?? kafka,
      workerId: `m5-tester-${randomUUID()}`,
      batchSize: 50,
      leaseSeconds: 5,
      maxAttempts: options?.maxAttempts ?? 10,
      hooks: options?.hooks,
    });
  }

  async function waitForEvent(
    eventId: string,
    predicate: (row: {
      publishedAt: Date | null;
      deadLetteredAt: Date | null;
      lastError: string | null;
    }) => boolean,
    kafkaClient?: Kafka,
    maxAttempts?: number,
  ) {
    const started = Date.now();
    while (Date.now() - started < 15_000) {
      const row = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: eventId } });
      if (predicate(row)) {
        return row;
      }
      await relayOnce({ kafkaClient, maxAttempts });
    }
    throw new Error(`Timed out waiting for outbox event ${eventId}`);
  }

  async function consumeEvent(eventId: string, topic = DOMAIN_EVENTS_TOPIC) {
    const consumer = kafka.consumer({ groupId: `m5-consume-${randomUUID()}` });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    const found = await new Promise<{ key: string | null; value: string }>((resolve, reject) => {
      const timeout = setTimeout(() => {
        reject(new Error(`Timed out consuming event ${eventId} from ${topic}`));
      }, 15_000);
      void consumer.run({
        eachMessage: async ({ message }) => {
          const value = message.value?.toString('utf8') ?? '';
          if (!value.includes(eventId)) {
            return;
          }
          clearTimeout(timeout);
          resolve({
            key: message.key?.toString('utf8') ?? null,
            value,
          });
        },
      });
    });
    await consumer.disconnect();
    return found;
  }

  it('bootstraps domain and dead-letter topics and does not auto-create others', async () => {
    const admin = kafka.admin();
    await admin.connect();
    const topics = await admin.listTopics();
    await admin.disconnect();
    expect(topics).toEqual(expect.arrayContaining([DOMAIN_EVENTS_TOPIC, DOMAIN_EVENTS_DLQ_TOPIC]));

    const producer = kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    await expect(
      producer.send({
        topic: `m5-missing-${randomUUID()}`,
        messages: [{ key: 'x', value: 'y' }],
      }),
    ).rejects.toThrow();
    await producer.disconnect();
  }, 20_000);

  it('publishes a claimed event, uses the aggregate id as the Kafka key, then marks published', async () => {
    const event = await insertEvent();
    await waitForEvent(event.id, (row) => row.publishedAt !== null);

    const stored = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(stored.publishedAt).not.toBeNull();
    expect(stored.lockedBy).toBeNull();

    const message = await consumeEvent(event.id);
    expect(message.key).toBe(event.aggregateId);
    const envelope = parseEventEnvelope(JSON.parse(message.value) as unknown);
    expect(envelope.event_id).toBe(event.id);
    expect(envelope.aggregate_id).toBe(event.aggregateId);
    expect(envelope.schema_version).toBe(1);
    expect(envelope.causation_id).toBe(event.id);
  }, 20_000);

  it('does not hold a DB row lock during Kafka publish', async () => {
    const event = await insertEvent();
    let lockedDuringPublish = false;
    let sawEvent = false;

    for (let attempt = 0; attempt < 20 && !sawEvent; attempt += 1) {
      await relayOnce({
        hooks: {
          afterPublishBeforeMark: async (claimed) => {
            if (claimed.id !== event.id) {
              return;
            }
            sawEvent = true;
            const other = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
            try {
              await other.$queryRaw`
                SELECT id FROM outbox_events WHERE id = ${event.id}::uuid FOR UPDATE NOWAIT
              `;
            } catch {
              lockedDuringPublish = true;
            } finally {
              await other.$disconnect();
            }
          },
        },
      });
    }

    expect(sawEvent).toBe(true);
    expect(lockedDuringPublish).toBe(false);
  }, 20_000);

  it('reclaims an event after lease expiry', async () => {
    const event = await insertEvent();
    let claimed = false;
    for (let attempt = 0; attempt < 20 && !claimed; attempt += 1) {
      const batch = await claimOutboxBatch(prisma, {
        workerId: 'm5-lease-a',
        batchSize: 50,
        leaseSeconds: 1,
      });
      claimed = batch.some((row) => row.id === event.id);
    }
    expect(claimed).toBe(true);

    const blocked = await claimOutboxBatch(prisma, {
      workerId: 'm5-lease-b',
      batchSize: 50,
      leaseSeconds: 1,
    });
    expect(blocked.some((row) => row.id === event.id)).toBe(false);

    await new Promise((resolve) => {
      setTimeout(resolve, 1200);
    });

    let reclaimed = false;
    for (let attempt = 0; attempt < 20 && !reclaimed; attempt += 1) {
      const batch = await claimOutboxBatch(prisma, {
        workerId: 'm5-lease-c',
        batchSize: 50,
        leaseSeconds: 5,
      });
      reclaimed = batch.some((row) => row.id === event.id);
    }
    expect(reclaimed).toBe(true);
    const stored = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(stored.attemptCount).toBeGreaterThanOrEqual(2);
    expect(stored.publishedAt).toBeNull();
  }, 20_000);

  it('republishes after a crash between Kafka ack and published_at', async () => {
    const event = await insertEvent();
    let crashed = false;
    for (let attempt = 0; attempt < 20 && !crashed; attempt += 1) {
      try {
        await relayOnce({
          hooks: {
            afterPublishBeforeMark: async (claimed) => {
              if (claimed.id === event.id) {
                throw new Error('simulated crash after publish');
              }
            },
          },
        });
      } catch (error: unknown) {
        if (error instanceof Error && error.message.includes('simulated crash after publish')) {
          crashed = true;
        } else {
          throw error;
        }
      }
    }
    expect(crashed).toBe(true);

    const afterCrash = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(afterCrash.publishedAt).toBeNull();

    await prisma.outboxEvent.update({
      where: { id: event.id },
      data: { leaseExpiresAt: new Date(0), availableAt: new Date(0) },
    });

    await waitForEvent(event.id, (row) => row.publishedAt !== null);
    const message = await consumeEvent(event.id);
    expect(message.key).toBe(event.aggregateId);
  }, 20_000);

  it('keeps events queued through a Kafka outage without using up their attempts', async () => {
    await disconnectKafkaProducer();
    const failingKafka = new Kafka({
      clientId: `m5-fail-${randomUUID()}`,
      brokers: ['127.0.0.1:1'],
      connectionTimeout: 500,
      requestTimeout: 500,
      retry: { retries: 0 },
    });

    const event = await insertEvent('order.accepted');
    for (let attempt = 0; attempt < 5; attempt += 1) {
      const result = await relayOnce({ kafkaClient: failingKafka, maxAttempts: 1 });
      expect(result.released).toBeGreaterThan(0);
      expect(result.deadLettered).toBe(0);
    }
    const afterOutage = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(afterOutage).toMatchObject({
      publishedAt: null,
      deadLetteredAt: null,
      attemptCount: 0,
      lockedBy: null,
    });
    expect(afterOutage.lastError).toBeTruthy();

    await disconnectKafkaProducer();
    const published = await waitForEvent(event.id, (row) => row.publishedAt !== null);
    expect(published.deadLetteredAt).toBeNull();
  }, 20_000);

  it('retries an invalid event with backoff, then dead-letters it without deleting the row', async () => {
    const event = await insertEvent('order.ready');
    await prisma.outboxEvent.update({
      where: { id: event.id },
      data: { payload: { event_id: event.id, note: 'not an envelope' } },
    });
    const healthy = await insertEvent('order.accepted');

    const afterRetry = await waitForEvent(event.id, (row) => row.lastError !== null, kafka, 2);
    expect(afterRetry.deadLetteredAt).toBeNull();
    expect(afterRetry.availableAt.getTime()).toBeGreaterThan(Date.now() - 1000);
    await waitForEvent(healthy.id, (row) => row.publishedAt !== null, kafka, 2);

    const afterDead = await waitForEvent(event.id, (row) => row.deadLetteredAt !== null, kafka, 2);
    expect(afterDead.publishedAt).toBeNull();
    expect(afterDead.id).toBe(event.id);
  }, 20_000);

  it('rejects stale completion from a previous lease owner and lets the new owner finish', async () => {
    const event = await insertEvent();
    const workerA = `m5-fence-a-${randomUUID()}`;
    const workerB = `m5-fence-b-${randomUUID()}`;

    let claimedByA = false;
    for (let attempt = 0; attempt < 20 && !claimedByA; attempt += 1) {
      const batch = await claimOutboxBatch(prisma, {
        workerId: workerA,
        batchSize: 50,
        leaseSeconds: 1,
      });
      claimedByA = batch.some((row) => row.id === event.id);
    }
    expect(claimedByA).toBe(true);

    await new Promise((resolve) => {
      setTimeout(resolve, 1200);
    });

    let claimedByB = false;
    for (let attempt = 0; attempt < 20 && !claimedByB; attempt += 1) {
      const batch = await claimOutboxBatch(prisma, {
        workerId: workerB,
        batchSize: 50,
        leaseSeconds: 30,
      });
      claimedByB = batch.some((row) => row.id === event.id);
    }
    expect(claimedByB).toBe(true);

    const afterBClaim = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(afterBClaim.lockedBy).toBe(workerB);
    expect(afterBClaim.leaseExpiresAt).not.toBeNull();
    const bLeaseExpiresAt = afterBClaim.leaseExpiresAt!.toISOString();
    const bLockedAt = afterBClaim.lockedAt?.toISOString() ?? null;

    expect(
      await markOutboxRetry(prisma, {
        eventId: event.id,
        workerId: workerA,
        lastError: 'stale retry from worker A',
        delayMs: 60_000,
      }),
    ).toBe(false);
    expect(
      await markOutboxPublished(prisma, {
        eventId: event.id,
        workerId: workerA,
      }),
    ).toBe(false);
    expect(
      await markOutboxDeadLettered(prisma, {
        eventId: event.id,
        workerId: workerA,
        lastError: 'stale dead-letter from worker A',
      }),
    ).toBe(false);

    const afterStale = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(afterStale.lockedBy).toBe(workerB);
    expect(afterStale.leaseExpiresAt?.toISOString()).toBe(bLeaseExpiresAt);
    expect(afterStale.lockedAt?.toISOString() ?? null).toBe(bLockedAt);
    expect(afterStale.publishedAt).toBeNull();
    expect(afterStale.deadLetteredAt).toBeNull();
    expect(afterStale.lastError).not.toBe('stale retry from worker A');
    expect(afterStale.lastError).not.toBe('stale dead-letter from worker A');

    expect(
      await markOutboxPublished(prisma, {
        eventId: event.id,
        workerId: workerB,
      }),
    ).toBe(true);

    const completed = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });
    expect(completed.publishedAt).not.toBeNull();
    expect(completed.lockedBy).toBeNull();
    expect(completed.leaseExpiresAt).toBeNull();
  }, 20_000);
});
