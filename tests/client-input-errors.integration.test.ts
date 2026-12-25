import { randomUUID } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import { PrismaClient } from '@prisma/client';
import express, { type Express } from 'express';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { errorHandler } from '../src/shared/errors/error-handler.js';
import {
  createOrderUntil,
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

const UNSTORABLE = [
  ['NUL', 'a\u0000b'],
  ['a lone high surrogate', 'a\ud83c'],
  ['a lone low surrogate', '\udf45b'],
] as const;

/** G1-06: bad client input is a 4xx, and server faults are never disguised as one. */
describe('client input errors', () => {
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

  afterAll(async () => {
    await prisma?.$disconnect();
    await database?.drop();
  }, 30_000);

  const sendOrder = (line1: string) =>
    postOrder(app, {
      customer: actors.customers[0]!,
      restaurantId: actors.restaurants[0]!.id,
      menuItemId,
      line1,
    });

  it.each(['/api/orders/%', '/api/orders/%zz', '/api/restaurants/%E0%A4%A/menu'])(
    'returns 400 for the badly encoded URL %s',
    async (url) => {
      const response = await request(app)
        .get(url)
        .set('Authorization', `Bearer ${actors.customers[0]!.token}`);
      expect(response.status).toBe(400);
      expect(response.body).toEqual({
        error: { code: 'BAD_REQUEST', message: expect.any(String), details: [] },
        request_id: response.headers['x-request-id'],
      });
    },
  );

  it.each(['/api/orders', '/api/payments/webhook', '/api/eval/actors'])(
    'rejects unreadable bodies on %s without a 500',
    async (url) => {
      const post = (headers: Record<string, string>, body: Buffer) => {
        const pending = request(app).post(url).set({ 'Content-Type': 'application/json' });
        return pending
          .set(headers)
          .serialize((value: unknown) => value as string)
          .send(body as unknown as string);
      };
      const json = Buffer.from('{"a":1}');
      const charset = await post({ 'Content-Type': 'application/json; charset=nope' }, json);
      expect([charset.status, charset.body.error.code]).toEqual([415, 'UNSUPPORTED_MEDIA_TYPE']);
      const encoding = await post({ 'Content-Encoding': 'nope' }, json);
      expect([encoding.status, encoding.body.error.code]).toEqual([415, 'UNSUPPORTED_MEDIA_TYPE']);

      for (const corrupt of [Buffer.from('not gzip'), gzipSync(json).subarray(0, 12)]) {
        const response = await post({ 'Content-Encoding': 'gzip' }, corrupt);
        expect([response.status, response.body.error.code]).toEqual([400, 'BAD_REQUEST']);
        expect(JSON.stringify(response.body)).not.toMatch(/zlib|header check|unexpected end/i);
      }
    },
  );

  it.each(UNSTORABLE)('rejects %s in the address, reason and webhook ID', async (_name, text) => {
    const before = await prisma.order.count();
    const address = await sendOrder(text);
    expect([address.status, address.body.error.code]).toEqual([422, 'VALIDATION_ERROR']);
    expect(await prisma.order.count()).toBe(before);

    const order = await createOrderUntil(app, env, actors, 'ACCEPTED');
    const cancelled = await postStatus(app, actors.restaurants[0]!, order.id, 'CANCELLED', text);
    expect([cancelled.status, cancelled.body.error.code]).toEqual([422, 'VALIDATION_ERROR']);
    const stored = await prisma.order.findUniqueOrThrow({ where: { id: order.id } });
    expect(stored.status).toBe('ACCEPTED');

    const unpaid = await createOrderUntil(app, env, actors, 'PLACED');
    const paid = await postPayment(app, env.WEBHOOK_SECRET, unpaid, `evt_${text}`);
    expect([paid.status, paid.body.error.code]).toEqual([422, 'VALIDATION_ERROR']);
    const unchanged = await prisma.order.findUniqueOrThrow({ where: { id: unpaid.id } });
    expect(unchanged.paymentStatus).toBe('PENDING');
  });

  it('still stores emoji and other scripts unchanged', async () => {
    const line1 = '12 टमाटर Road 🍅 \u200d é';
    const response = await sendOrder(line1);
    expect(response.status).toBe(200);
    const stored = await prisma.order.findUniqueOrThrow({ where: { id: response.body.id } });
    expect(stored.deliveryLine1).toBe(line1);
  });

  it('returns 403 for a valid token whose customer does not exist', async () => {
    const userId = randomUUID();
    const token = await signAccessToken({ userId, role: 'CUSTOMER' }, env, 600);
    const response = await postOrder(app, {
      customer: { id: userId, token },
      restaurantId: actors.restaurants[0]!.id,
      menuItemId,
    });
    expect([response.status, response.body.error.code]).toEqual([403, 'FORBIDDEN']);
  });

  it.each([
    ['status only', { status: 404 }],
    ['status and statusCode without expose', { status: 400, statusCode: 400 }],
    ['an exposed server status', { status: 503, statusCode: 503, expose: true }],
    ['a provider error', { status: 429, code: 'RESOURCE_EXHAUSTED' }],
  ])('keeps 500 for an unexpected error carrying %s', async (_name, properties) => {
    const faulty = express();
    faulty.get('/boom', () => {
      throw Object.assign(new Error('internal detail'), properties);
    });
    faulty.use(errorHandler);
    const response = await request(faulty).get('/boom');
    expect([response.status, response.body.error.code]).toEqual([500, 'INTERNAL_ERROR']);
    expect(JSON.stringify(response.body)).not.toContain('internal detail');
  });
});
