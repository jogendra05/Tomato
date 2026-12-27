import { once } from 'node:events';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import express, { type Express } from 'express';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { openApiDocsHtml } from '../src/docs/html.js';
import { openApiDocument, type JsonSchema } from '../src/docs/openapi.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { createMockSupportProvider } from '../src/modules/support/provider.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import type { TrackingHub } from '../src/modules/tracking/hub.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  readMenuItemId,
  requireTestEnv,
  seedActors,
  signWebhook,
  type Actor,
  type SeededActors,
  type TempDatabase,
} from './helpers/integration.js';
import { schemaProblems } from './helpers/openapi.js';

const { schemas } = openApiDocument.components;

type Method = 'get' | 'post';
type RouterLike = { stack?: Array<{ route?: { path: string; methods: Record<string, boolean> } }> };

function operation(method: Method, path: string) {
  const found = openApiDocument.paths[path]?.[method];
  if (!found) {
    throw new Error(`${method} ${path} is not documented`);
  }
  return found;
}

/** The published contract must describe the real API. */
describe('OpenAPI contract', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: Express;
  let actors: SeededActors;
  const mounted = new Set<string>();

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'), { lazyConnect: true });
    await redis.connect();
    env = integrationEnv(database.url);

    // Express 5 does not keep mount paths, so record them while the app is built.
    const use = vi.spyOn(express.application, 'use');
    app = createApp({ env, prisma, redis });
    for (const [prefix, router] of use.mock.calls as unknown as Array<[unknown, RouterLike]>) {
      for (const layer of (typeof prefix === 'string' && router?.stack) || []) {
        for (const method of Object.keys(layer.route?.methods ?? {})) {
          const path = `${String(prefix)}${layer.route!.path}`.replace(/\/$/, '');
          mounted.add(`${method} ${path.replace(/:(\w+)/g, '{$1}')}`);
        }
      }
    }
    use.mockRestore();
    for (const layer of (app.router as unknown as RouterLike).stack ?? []) {
      for (const method of Object.keys(layer.route?.methods ?? {})) {
        mounted.add(`${method} ${layer.route!.path}`);
      }
    }
  }, 60_000);

  afterAll(async () => {
    await (app?.locals.trackingHub as TrackingHub | undefined)?.close();
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  beforeEach(async () => {
    actors = await seedActors(app, { customers: 2 });
  });

  /** Sends a real request and checks both bodies and the status against the document. */
  async function call(options: {
    method: Method;
    path: string;
    params?: Record<string, string>;
    actor?: Actor;
    headers?: Record<string, string>;
    body?: unknown;
    status: number;
    on?: Express;
  }): Promise<request.Response> {
    const documented = operation(options.method, options.path);
    const url = options.path.replace(/\{(\w+)\}/g, (_match, name: string) => {
      return options.params?.[name] ?? '';
    });
    const pending = request(options.on ?? app)[options.method](url);
    if (options.actor) {
      pending.set('Authorization', `Bearer ${options.actor.token}`);
    }
    if (options.headers) {
      pending.set(options.headers);
    }
    if (options.body !== undefined) {
      const media = documented.requestBody?.content['application/json'];
      expect(media, `${options.path} documents a body`).toBeDefined();
      const invalid = schemaProblems(schemas, media!.schema, options.body).length > 0;
      expect([options.path, invalid]).toEqual([options.path, options.status === 422]);
      pending.set('Content-Type', 'application/json').send(JSON.stringify(options.body));
    }
    const response = await pending;
    expect([options.path, response.status]).toEqual([options.path, options.status]);
    const media = documented.responses[String(options.status)]?.content?.['application/json'];
    expect(media, `${options.path} documents ${options.status}`).toBeDefined();
    expect(schemaProblems(schemas, media!.schema, response.body)).toEqual([]);
    return response;
  }

  it('documents every mounted route and mounts every documented one', () => {
    const documented = Object.entries(openApiDocument.paths).flatMap(([path, methods]) =>
      Object.keys(methods).map((method) => `${method} ${path}`),
    );
    const contractRoutes = ['get /openapi.json', 'get /docs'];
    expect([...mounted].sort()).toEqual([...documented, ...contractRoutes].sort());
  });

  it('is internally consistent', () => {
    const text = JSON.stringify(openApiDocument);
    for (const [, name] of text.matchAll(/#\/components\/schemas\/(\w+)/g)) {
      expect(schemas, name).toHaveProperty(name!);
    }
    for (const [path, methods] of Object.entries(openApiDocument.paths)) {
      for (const item of Object.values(methods)) {
        const names = [...path.matchAll(/\{(\w+)\}/g)].map(([, name]) => name);
        const parameters = (item.parameters ?? []).filter((parameter) => parameter.in === 'path');
        expect(parameters.map((parameter) => parameter.name)).toEqual(names);
        for (const entry of item.security.flatMap((security) => Object.keys(security))) {
          expect(openApiDocument.components.securitySchemes).toHaveProperty(entry);
        }
      }
    }
  });

  it('matches real requests and responses through the whole lifecycle', async () => {
    const customer = actors.customers[0]!;
    const restaurant = actors.restaurants[0]!;
    const rider = actors.riders[0]!;
    await call({ method: 'get', path: '/health/live', status: 200 });
    await call({ method: 'get', path: '/health', status: 503 });
    const up = async () => undefined;
    const healthy = createApp({ checkers: { postgres: up, redis: up, kafka: up } });
    await call({ method: 'get', path: '/health', status: 200, on: healthy });
    await call({
      method: 'post',
      path: '/api/eval/actors',
      body: {
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      },
      status: 200,
    });

    const menu = await call({
      method: 'get',
      path: '/api/restaurants/{restaurantId}/menu',
      params: { restaurantId: restaurant.id },
      status: 200,
    });
    const created = await call({
      method: 'post',
      path: '/api/orders',
      actor: customer,
      headers: { 'Idempotency-Key': randomUUID() },
      body: {
        restaurant_id: restaurant.id,
        items: [{ menu_item_id: menu.body.items[0].id, quantity: 2 }],
        delivery_address: { line1: 'Contract Road', ...actors.near },
      },
      status: 200,
    });
    const order = { id: created.body.id as string };

    const event = {
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: created.body.total as number },
    };
    const pay = (status: number) =>
      call({
        method: 'post',
        path: '/api/payments/webhook',
        headers: { 'X-Signature': signWebhook(env.WEBHOOK_SECRET, JSON.stringify(event)) },
        body: event,
        status,
      });
    await pay(200);
    await pay(409);

    const move = (actor: Actor, status: string) =>
      call({
        method: 'post',
        path: '/api/orders/{id}/status',
        params: order,
        actor,
        body: { status },
        status: 200,
      });
    await call({
      method: 'post',
      path: '/api/riders/{id}/location',
      params: { id: rider.id },
      actor: rider,
      body: { ...actors.near, sequence: 1 },
      status: 200,
    });
    await move(restaurant, 'ACCEPTED');
    await move(restaurant, 'READY');

    for (const action of ['reject', 'accept'] as const) {
      // A rejection starts a cooldown, so allow the same rider again at once.
      await prisma.offer.updateMany({
        where: { orderId: order.id },
        data: { createdAt: new Date(0), rejectedAt: new Date(0) },
      });
      await handleDispatchRequested({ prisma, redis, env, orderId: order.id });
      const offers = await call({
        method: 'get',
        path: '/api/riders/{id}/offers',
        params: { id: rider.id },
        actor: rider,
        status: 200,
      });
      expect(offers.body.offers).toHaveLength(1);
      await call({
        method: 'post',
        path: `/api/riders/{id}/offers/{offerId}/${action}`,
        params: { id: rider.id, offerId: offers.body.offers[0].offer_id },
        actor: rider,
        status: 200,
      });
    }

    const tracked = await call({
      method: 'get',
      path: '/api/orders/{id}',
      params: order,
      actor: customer,
      status: 200,
    });
    expect(tracked.body.eta_minutes).toEqual(expect.any(Number));

    const answer = await call({
      method: 'post',
      path: '/api/support/ask',
      actor: customer,
      body: { order_id: order.id, question: 'Where is my order?' },
      status: 200,
    });
    expect(answer.body.facts.rider_location).not.toBeNull();
    expect(schemaProblems(schemas, schemas.TrackingSnapshot!, await readSnapshot())).toEqual([]);
    await move(rider, 'PICKED_UP');
    await move(rider, 'DELIVERED');

    const admin = await prisma.user.create({ data: { role: 'ADMIN' } });
    const token = await signAccessToken({ userId: admin.id, role: 'ADMIN' }, env, 60);
    const delays = await call({
      method: 'get',
      path: '/api/ops/delays',
      actor: { id: admin.id, token },
      status: 200,
    });
    expect(delays.body.items.length).toBeGreaterThan(0);

    async function readSnapshot(): Promise<unknown> {
      const server: Server = createServer(app).listen(0, '127.0.0.1');
      await once(server, 'listening');
      const abort = new AbortController();
      try {
        const { port } = server.address() as AddressInfo;
        const response = await fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/track`, {
          headers: { Authorization: `Bearer ${customer.token}` },
          signal: abort.signal,
        });
        expect(response.headers.get('content-type')).toContain('text/event-stream');
        const reader = response.body!.getReader();
        let text = '';
        while (!text.includes('\n\n')) {
          const chunk = await reader.read();
          if (chunk.done) {
            break;
          }
          text += Buffer.from(chunk.value).toString('utf8');
        }
        return JSON.parse(/^data: (.+)$/m.exec(text)![1]!) as unknown;
      } finally {
        abort.abort();
        server.closeAllConnections();
        server.close();
      }
    }
  }, 30_000);

  it('matches sign-up, login and the current account', async () => {
    const signup = { method: 'post', path: '/api/auth/signup' } as const;
    const login = { method: 'post', path: '/api/auth/login' } as const;
    const me = { method: 'get', path: '/api/auth/me' } as const;
    const account = { email: `${randomUUID()}@tomato.test`, password: 'secret1' };
    const body = { ...account, role: 'RESTAURANT', lat: 1, lng: 1 };
    await call({ ...signup, body, status: 201 });
    await call({ ...signup, body, status: 409 });
    for (const invalid of [
      { ...account, role: 'ADMIN' },
      { ...account, role: 'RESTAURANT' },
      { ...account, role: 'CUSTOMER', capacity: 2 },
      { ...account, role: 'RIDER', capacity: 0 },
    ]) {
      await call({ ...signup, body: invalid, status: 422 });
    }
    const session = await call({ ...login, body: account, status: 200 });
    await call({ ...login, body: { ...account, password: 'wrong' }, status: 401 });
    const actor = { id: session.body.user.id as string, token: session.body.token as string };
    await call({ ...me, actor, status: 200 });
    await call({ ...me, actor: actors.riders[0]!, status: 200 });
    await call({ ...me, status: 401 });
  });

  it('documents the errors that routes really return', async () => {
    const customer = actors.customers[0]!;
    const other = actors.customers[1]!;
    const rider = actors.riders[0]!;
    const order = await createOrderUntil(app, env, actors, 'PLACED');
    const params = { id: order.id };
    const status = { method: 'post', path: '/api/orders/{id}/status', params } as const;
    await call({ ...status, body: { status: 'ACCEPTED' }, status: 401 });
    await call({ ...status, actor: other, body: { status: 'CANCELLED' }, status: 403 });
    const restaurant = actors.restaurants[0]!;
    await call({ ...status, actor: restaurant, body: { status: 'ACCEPTED' }, status: 409 });
    await call({ ...status, actor: restaurant, body: { status: 'PLACED' }, status: 422 });
    const missing = { id: randomUUID() };
    await call({
      method: 'get',
      path: '/api/orders/{id}',
      params: missing,
      actor: customer,
      status: 404,
    });

    const create = { method: 'post', path: '/api/orders', actor: customer } as const;
    const body = {
      restaurant_id: restaurant.id,
      items: [{ menu_item_id: await readMenuItemId(app, restaurant.id), quantity: 1 }],
      delivery_address: { line1: 'x', lat: 1, lng: 1 },
    };
    const headers = { 'Idempotency-Key': randomUUID() };
    await call({ ...create, headers, body, status: 200 });
    const reused = { ...body, delivery_address: { line1: 'y', lat: 1, lng: 1 } };
    await call({ ...create, headers, body: reused, status: 409 });
    for (const invalid of [
      { ...body, delivery_address: { line1: 'x', lat: 91, lng: 1 } },
      { ...body, items: [] },
      { ...body, items: [{ ...body.items[0], quantity: 0 }] },
      { ...body, restaurant_id: 'nope' },
    ]) {
      await call({ ...create, headers, body: invalid, status: 422 });
    }

    const location = {
      method: 'post',
      path: '/api/riders/{id}/location',
      params: { id: rider.id },
      actor: rider,
    } as const;
    await call({ ...location, body: { ...actors.near, sequence: 5 }, status: 200 });
    await call({ ...location, body: { ...actors.near, sequence: 5 }, status: 409 });
    await call({ ...location, body: actors.near, status: 200 });
    await call({ ...location, body: { lat: 89, lng: 0, sequence: 7 }, status: 422 });
    await prisma.user.update({ where: { id: rider.id }, data: { isActive: false } });
    await call({ ...location, body: { ...actors.near, sequence: 7 }, status: 404 });
    expect(operation('post', location.path).description).toMatch(/deactivated rider gets 404/i);
  });

  it('sends Retry-After with every rate limit, and not when support is busy', async () => {
    const limited = createApp({
      env: {
        ...env,
        WEBHOOK_RATE_LIMIT_PER_MINUTE: 1,
        EVAL_RATE_LIMIT_PER_MINUTE: 1,
        AUTH_RATE_LIMIT_PER_MINUTE: 1,
        SUPPORT_RATE_LIMIT_PER_MINUTE: 1,
      },
      prisma,
      redis,
    });
    for (const path of ['/api/payments/webhook', '/api/eval/actors', '/api/auth/login']) {
      await request(limited).post(path).send({});
      const response = await call({ method: 'post', path, on: limited, status: 429 });
      expect(response.headers).toHaveProperty('retry-after');
      expect(operation('post', path).responses['429']!.headers).toHaveProperty('Retry-After');
    }

    const order = await createOrderUntil(app, env, actors, 'PLACED');
    const question = {
      method: 'post',
      path: '/api/support/ask',
      body: { order_id: order.id, question: 'Where is it?' },
      on: limited,
    } as const;
    await request(limited)
      .post(question.path)
      .set('Authorization', `Bearer ${actors.customers[0]!.token}`)
      .send(question.body);
    const tooMany = await call({ ...question, actor: actors.customers[0]!, status: 429 });
    expect(tooMany.headers).toHaveProperty('retry-after');
    expect(tooMany.body.error.code).toBe('RATE_LIMITED');
    expect(operation('post', question.path).responses['429']!.headers).toHaveProperty(
      'Retry-After',
    );

    const busy = createApp({
      env: { ...env, AI_MAX_CONCURRENCY: 1 },
      prisma,
      redis,
      supportProvider: createMockSupportProvider({ delayMs: 1500 }),
    });
    const ask = {
      method: 'post',
      path: '/api/support/ask',
      actor: actors.customers[0]!,
      body: { order_id: order.id, question: 'Where is it?' },
      on: busy,
    } as const;
    const first = call({ ...ask, status: 200 });
    await new Promise((resolve) => {
      setTimeout(resolve, 500);
    });
    const refused = await call({ ...ask, status: 429 });
    await first;
    await (busy.locals.trackingHub as TrackingHub).close();
    expect(refused.body.error.code).toBe('SUPPORT_BUSY');
    expect(refused.headers).not.toHaveProperty('retry-after');
    const { description } = operation('post', question.path).responses['429']!;
    expect(description).toContain('SUPPORT_BUSY');
    expect(description).toContain('RATE_LIMITED');
  });

  it('serves the same document, and a script-free page that escapes HTML', async () => {
    expect((await request(app).get('/openapi.json')).body).toEqual(
      JSON.parse(JSON.stringify(openApiDocument)),
    );
    const page = await request(app).get('/docs');
    expect(page.headers['content-type']).toContain('text/html');
    expect(page.headers['content-security-policy']).toContain("script-src 'self'");
    expect(page.text).not.toMatch(/<script/i);
    for (const path of Object.keys(openApiDocument.paths)) {
      expect(page.text).toContain(path);
    }
    for (const name of Object.keys(schemas)) {
      expect(page.text).toContain(`id="schema-${name}"`);
    }

    const attack = `"><img src=x onerror=alert(1)>&`;
    const hostile = structuredClone(openApiDocument);
    hostile.info.description = attack;
    const health = hostile.paths['/health/live']!.get!;
    health.summary = attack;
    health.description = attack;
    health.parameters = [
      { name: attack, in: 'query', required: true, description: attack, schema: {} },
    ];
    health.security = [{ [attack]: [] }];
    health.responses['200'] = {
      description: attack,
      content: { [attack]: { schema: { $ref: `#/components/schemas/${attack}` } } },
    };
    hostile.paths[`/x${attack}`] = { get: health };
    hostile.components.schemas[attack] = { description: attack } as JsonSchema;
    hostile.components.securitySchemes[attack] = { description: attack };
    const html = openApiDocsHtml(hostile);
    expect(html).not.toContain('<img');
    expect(html).toContain('&lt;img src=x onerror=alert(1)&gt;&amp;');
  });
});
