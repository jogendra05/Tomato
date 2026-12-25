import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import pino from 'pino';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { parseEventEnvelope } from '../src/shared/kafka/event-envelope.js';
import { createLogger, setLogger } from '../src/shared/observability/logger.js';
import {
  createTempDatabase,
  integrationEnv,
  postOrder,
  postPayment,
  postStatus,
  readMenuItemId,
  seedActors,
  type SeededActors,
  type TempDatabase,
} from './helpers/integration.js';

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

/** G1-11: an event must lead back to the request that caused it. */
describe('event correlation IDs', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let env: Env;
  let app: Express;
  let actors: SeededActors;
  let menuItemId: string;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    env = integrationEnv(database.url);
    app = createApp({ env, prisma });
    actors = await seedActors(app);
    menuItemId = await readMenuItemId(app, actors.restaurants[0]!.id);
  }, 60_000);

  afterEach(() => {
    setLogger(createLogger({ level: 'silent', name: 'tomato-test' }));
  });

  afterAll(async () => {
    await prisma?.$disconnect();
    await database?.drop();
  }, 30_000);

  const create = (requestId: string) =>
    postOrder(app, {
      customer: actors.customers[0]!,
      restaurantId: actors.restaurants[0]!.id,
      menuItemId,
    }).set('X-Request-Id', requestId);

  async function envelopes(orderId: string) {
    const rows = await prisma.outboxEvent.findMany({ where: { aggregateId: orderId } });
    return rows.map((row) => {
      const envelope = parseEventEnvelope(row.payload);
      expect(envelope.event_id).toBe(row.id);
      expect(envelope.event_id).not.toBe(envelope.correlation_id);
      return envelope;
    });
  }

  async function correlationOf(orderId: string, eventType: string): Promise<string | undefined> {
    const matches = (await envelopes(orderId)).filter((event) => event.event_type === eventType);
    expect(matches).toHaveLength(1);
    return matches[0]!.correlation_id;
  }

  it('carries a UUID request ID through create, webhook and status', async () => {
    const restaurant = actors.restaurants[0]!;
    const ids = {
      create: randomUUID(),
      pay: randomUUID(),
      accept: randomUUID(),
      ready: randomUUID().toUpperCase(),
    };
    const created = await create(ids.create);
    expect(created.status).toBe(200);
    expect(created.headers['x-request-id']).toBe(ids.create);
    const order = created.body as { id: string; total: number };
    const responses = [
      await postPayment(app, env.WEBHOOK_SECRET, order).set('X-Request-Id', ids.pay),
      await postStatus(app, restaurant, order.id, 'ACCEPTED').set('X-Request-Id', ids.accept),
      await postStatus(app, restaurant, order.id, 'READY').set('X-Request-Id', ids.ready),
    ];
    expect(responses.map((response) => response.status)).toEqual([200, 200, 200]);

    expect(await correlationOf(order.id, 'order.created')).toBe(ids.create);
    expect(await correlationOf(order.id, 'payment.succeeded')).toBe(ids.pay);
    expect(await correlationOf(order.id, 'order.accepted')).toBe(ids.accept);
    expect(await correlationOf(order.id, 'order.ready')).toBe(ids.ready.toLowerCase());
    expect(await correlationOf(order.id, 'dispatch.requested')).toBe(ids.ready.toLowerCase());
  });

  it('generates a UUID for any other request ID and logs both together', async () => {
    const lines: string[] = [];
    setLogger(pino({ level: 'info' }, { write: (line: string) => void lines.push(line) }));
    const requestId = 'client-trace-42';
    const created = await create(requestId);
    expect(created.headers['x-request-id']).toBe(requestId);

    const correlationId = await correlationOf(created.body.id, 'order.created');
    expect(correlationId).toMatch(UUID);
    const logged = lines
      .map((line) => JSON.parse(line) as Record<string, unknown>)
      .filter((line) => line.request_id === requestId);
    expect(logged).toContainEqual(
      expect.objectContaining({ correlation_id: correlationId, path: '/api/orders' }),
    );
  });

  it('keeps concurrent requests apart', async () => {
    const ids = Array.from({ length: 40 }, () => randomUUID());
    const created = await Promise.all(ids.map((id) => create(id)));
    const found = await Promise.all(
      created.map((response) => correlationOf(response.body.id, 'order.created')),
    );
    expect(found).toEqual(ids);
  });
});
