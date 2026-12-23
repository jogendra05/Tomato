import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { processWithInbox, recordConsumerEvent } from '../src/infrastructure/outbox/inbox.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const describeIntegration = databaseUrl ? describe : describe.skip;

describeIntegration('consumer inbox', () => {
  let prisma: PrismaClient;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  it('treats a duplicate consumer_name/event_id as a no-op', async () => {
    const consumerName = `m5-inbox-${randomUUID()}`;
    const eventId = randomUUID();

    expect(await recordConsumerEvent(prisma, consumerName, eventId)).toBe('recorded');
    expect(await recordConsumerEvent(prisma, consumerName, eventId)).toBe('duplicate');

    let runs = 0;
    const first = await processWithInbox(prisma, {
      consumerName,
      eventId,
      handler: async () => {
        runs += 1;
        return 'processed';
      },
    });
    const second = await processWithInbox(prisma, {
      consumerName,
      eventId,
      handler: async () => {
        runs += 1;
        return 'processed-again';
      },
    });

    expect(first.status).toBe('duplicate');
    expect(second.status).toBe('duplicate');
    expect(runs).toBe(0);
  });

  it('runs the handler once for a new inbox event', async () => {
    const consumerName = `m5-inbox-${randomUUID()}`;
    const eventId = randomUUID();
    let runs = 0;

    const result = await processWithInbox(prisma, {
      consumerName,
      eventId,
      handler: async () => {
        runs += 1;
        return 42;
      },
    });

    expect(result).toEqual({ status: 'processed', result: 42 });
    expect(runs).toBe(1);
  });
});
