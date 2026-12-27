import { randomUUID } from 'node:crypto';
import { Kafka, logLevel } from 'kafkajs';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { parseEventEnvelope } from '../src/shared/kafka/event-envelope.js';
import { startDispatchConsumer } from '../src/workers/dispatch.worker.js';
import { startOutboxRelay } from '../src/workers/outbox-relay.worker.js';
import { openDispatchFixture, pingRiders, type DispatchFixture } from './helpers/dispatch.js';
import { createOrderUntil, seedActors, waitFor } from './helpers/integration.js';

/** One correlation ID from the READY request to the end of dispatch. */
describe('event trace through the worker', () => {
  let fixture: DispatchFixture;
  let kafka: Kafka;

  beforeAll(async () => {
    fixture = await openDispatchFixture(14, {
      DISPATCH_RETRY_SECONDS: '1',
      DISPATCH_MAX_RETRIES: '5',
      WORKER_IDLE_POLL_SECONDS: '1',
    });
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
    await fixture?.close();
  }, 30_000);

  it('keeps the correlation and names the causing event through retry, offer and expiry', async () => {
    const { prisma, redis, env } = fixture;
    const app = createApp({ env, prisma, redis });
    const actors = await seedActors(app);
    const order = await createOrderUntil(app, env, actors, 'ACCEPTED');
    const requestId = randomUUID();
    const ready = await request(app)
      .post(`/api/orders/${order.id}/status`)
      .set('Authorization', `Bearer ${actors.restaurants[0]!.token}`)
      .set('X-Request-Id', requestId)
      .send({ status: 'READY' });
    expect(ready.status).toBe(200);

    const events = async () =>
      (
        await prisma.outboxEvent.findMany({
          where: { aggregateId: order.id },
          orderBy: { createdAt: 'asc' },
        })
      ).map((row) => parseEventEnvelope(row.payload));
    const requests = async () =>
      (await events()).filter((event) => event.event_type === 'dispatch.requested');

    const relay = startOutboxRelay({ prisma, kafka, env, workerId: 'trace-test' });
    const consumer = await startDispatchConsumer({ prisma, redis, kafka, env });
    try {
      // Nobody is near, so the first request ends in a stored retry.
      await waitFor('a retry', async () => (await requests()).length >= 2, 40_000);
      await pingRiders(redis, [actors.riders[0]!.id], actors.near);
      await waitFor('an offer', async () => (await prisma.offer.count()) === 1, 40_000);
    } finally {
      await consumer.stop();
      await relay.stop();
    }
    const chain = await requests();
    expect(chain[0]!.correlation_id).toBe(requestId);
    for (const [index, retry] of chain.slice(1).entries()) {
      expect(retry).toMatchObject({
        correlation_id: requestId,
        causation_id: chain[index]!.event_id,
      });
    }
    const offered = (await events()).find((event) => event.event_type === 'dispatch.offer_created');
    expect(offered).toMatchObject({
      correlation_id: requestId,
      causation_id: chain.at(-1)!.event_id,
    });

    await prisma.offer.updateMany({ data: { expiresAt: new Date(0) } });
    await expireDueOffers({ prisma, redis, env });
    const all = await events();
    const expired = all.find((event) => event.event_type === 'dispatch.offer_expired');
    expect(expired?.correlation_id).toBe(requestId);
    const next = await requests();
    expect(next).toHaveLength(chain.length + 1);
    expect(next.at(-1)!.correlation_id).toBe(requestId);
    expect(new Set(all.map((event) => event.event_id)).size).toBe(all.length);
  }, 120_000);
});
