import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import { Redis } from 'ioredis';
import { decodeJwt } from 'jose';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import type { TrackingHub } from '../src/modules/tracking/hub.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  postPing,
  requireTestEnv,
  seedActors,
  uniqueNear,
  type Actor,
  type TempDatabase,
} from './helpers/integration.js';
import {
  getFreePort,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  waitForOutput,
} from './helpers/process.js';

const PASSWORD = 'correct horse';
const newEmail = () => `${randomUUID()}@tomato.test`;

describe('sign-up and login', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: Express;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
    env = integrationEnv(database.url, { AUTH_RATE_LIMIT_PER_MINUTE: '100000' });
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await (app?.locals.trackingHub as TrackingHub | undefined)?.close();
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  const signUp = (body: object) => request(app).post('/api/auth/signup').send(body);
  const logIn = (email: string, password: string) =>
    request(app).post('/api/auth/login').send({ email, password });
  const me = (token: string) =>
    request(app).get('/api/auth/me').set('Authorization', `Bearer ${token}`);

  async function newActor(body: object): Promise<Actor> {
    const response = await signUp({ email: newEmail(), password: PASSWORD, ...body });
    expect(response.status).toBe(201);
    return { id: response.body.user.id, token: response.body.token };
  }

  it.each([
    ['CUSTOMER', {}],
    ['RESTAURANT', { lat: 19.076, lng: 72.8777 }],
    ['RIDER', { capacity: 3 }],
  ])('signs up a %s, logs in and reads the account', async (role, fields) => {
    const email = newEmail();
    const created = await signUp({ email, password: PASSWORD, role, name: ' Asha ', ...fields });
    expect(created.status).toBe(201);
    const user = { id: created.body.user.id, email, role, name: 'Asha' };
    expect(created.body).toEqual({ token: expect.any(String), user });

    const session = await logIn(email, PASSWORD);
    expect(session.status).toBe(200);
    expect(session.body).toEqual({ token: expect.any(String), user });
    for (const { token } of [created.body, session.body] as Array<{ token: string }>) {
      const current = await me(token);
      expect([current.status, current.body]).toEqual([200, { user }]);
      const { exp, iat } = decodeJwt(token);
      expect(exp! - iat!).toBe(env.JWT_TTL_SECONDS);
    }
  });

  it('stores the profile of each role and the defaults', async () => {
    const customer = await newActor({ role: 'CUSTOMER', name: 'Asha' });
    const restaurant = await newActor({ role: 'RESTAURANT', lat: 1.5, lng: -2.5 });
    const rider = await newActor({ role: 'RIDER' });
    expect(
      await prisma.customer.findUniqueOrThrow({ where: { userId: customer.id } }),
    ).toMatchObject({ displayName: 'Asha' });
    expect(
      await prisma.restaurant.findUniqueOrThrow({ where: { userId: restaurant.id } }),
    ).toMatchObject({ name: 'Restaurant', lat: 1.5, lng: -2.5, isActive: true });
    expect(await prisma.rider.findUniqueOrThrow({ where: { userId: rider.id } })).toMatchObject({
      capacity: 2,
      activeLoad: 0,
    });
    const menu = await request(app).get(`/api/restaurants/${restaurant.id}/menu`);
    expect(menu.body.items).toHaveLength(2);
    expect((await me(rider.token)).body.user.name).toBeNull();
  });

  it('refuses invalid sign-ups and stores nothing', async () => {
    const before = await prisma.user.count();
    const valid = { email: newEmail(), password: PASSWORD, role: 'CUSTOMER' };
    const place = { role: 'RESTAURANT', lat: 1, lng: 1 };
    for (const change of [
      { email: undefined },
      { email: 'no-at-sign' },
      { email: 'two@at@signs' },
      { email: '@' },
      { email: `${'a'.repeat(200)}@b` },
      { email: 'nul\0@tomato.test' },
      { email: 5 },
      { password: undefined },
      { password: '12345' },
      { password: 'x'.repeat(201) },
      { role: undefined },
      { role: 'ADMIN' },
      { role: 'customer' },
      { name: '  ' },
      { name: 'nul\0' },
      { isActive: true },
      { lat: 1, lng: 1 },
      { capacity: 2 },
      { role: 'RESTAURANT' },
      { ...place, lat: 86 },
      { ...place, lng: 181 },
      { ...place, lat: '1' },
      { ...place, capacity: 2 },
      { role: 'RIDER', lat: 1, lng: 1 },
      { role: 'RIDER', capacity: 0 },
      { role: 'RIDER', capacity: 1.5 },
      { role: 'RIDER', capacity: 2_147_483_648 },
    ]) {
      const response = await signUp({ ...valid, ...change });
      expect([change, response.status]).toEqual([change, 422]);
      expect(response.body.error.code).toBe('VALIDATION_ERROR');
    }
    expect(await prisma.user.count()).toBe(before);
    expect((await signUp(valid)).status).toBe(201);
    const shortest = { ...valid, email: newEmail(), password: '123456' };
    expect((await signUp(shortest)).status).toBe(201);
  });

  it('treats emails that differ in case and outer spaces as one', async () => {
    const email = newEmail();
    const created = await signUp({
      email: `  ${email.toUpperCase()} `,
      password: PASSWORD,
      role: 'CUSTOMER',
    });
    expect(created.body.user.email).toBe(email);
    expect((await logIn(` ${email.toUpperCase()}`, PASSWORD)).status).toBe(200);
    const again = await signUp({ email, password: 'another one', role: 'RIDER' });
    expect([again.status, again.body.error.code]).toEqual([409, 'EMAIL_TAKEN']);
    expect((await logIn(email, PASSWORD)).status).toBe(200);
  });

  it('creates one account for 20 simultaneous sign-ups with one email', async () => {
    const before = await prisma.user.count();
    const email = newEmail();
    const responses = await Promise.all(
      Array.from({ length: 20 }, () =>
        signUp({ email, password: PASSWORD, role: 'RESTAURANT', lat: 1, lng: 1 }),
      ),
    );
    const statuses = responses.map((response) => response.status).sort();
    expect(statuses).toEqual([201, ...Array.from({ length: 19 }, () => 409)]);
    expect(await prisma.user.count()).toBe(before + 1);
    expect((await logIn(email, PASSWORD)).status).toBe(200);
  });

  it('gives one answer for an unknown email, a wrong password and an inactive account', async () => {
    const email = newEmail();
    const inactive = newEmail();
    await newActor({ email, role: 'CUSTOMER' });
    const { id, token } = await newActor({ email: inactive, role: 'CUSTOMER' });
    await prisma.user.update({ where: { id }, data: { isActive: false } });

    const answers = [];
    for (const [address, password] of [
      [newEmail(), PASSWORD],
      [email, `${PASSWORD} `],
      [inactive, PASSWORD],
    ] as const) {
      const response = await logIn(address, password);
      answers.push([response.status, response.body.error]);
    }
    const refused = {
      code: 'INVALID_CREDENTIALS',
      message: 'Email or password is wrong.',
      details: [],
    };
    expect(answers).toEqual([
      [401, refused],
      [401, refused],
      [401, refused],
    ]);
    expect((await me(token)).status).toBe(401);
    for (const body of [{}, { email }, { email, password: '' }, { email, password: 'x', a: 1 }]) {
      expect((await request(app).post('/api/auth/login').send(body)).status).toBe(422);
    }
  });

  it('leaves evaluation actors as they are', async () => {
    const actors = await seedActors(app);
    for (const [role, [actor]] of [
      ['CUSTOMER', actors.customers],
      ['RESTAURANT', actors.restaurants],
      ['RIDER', actors.riders],
    ] as const) {
      const response = await me(actor!.token);
      expect([response.status, response.body]).toEqual([
        200,
        { user: { id: actor!.id, email: null, role, name: null } },
      ]);
      const { exp, iat } = decodeJwt(actor!.token);
      expect(exp! - iat!).toBe(env.EVAL_TOKEN_TTL_SECONDS);
    }
    expect((await request(app).get('/api/auth/me')).status).toBe(401);
  });

  it('lets signed-up people order, accept and ping', async () => {
    const near = uniqueNear();
    const customer = await newActor({ role: 'CUSTOMER' });
    const restaurant = await newActor({ role: 'RESTAURANT', ...near });
    const rider = await newActor({ role: 'RIDER' });
    expect((await postPing(app, rider, near)).status).toBe(200);
    const order = await createOrderUntil(
      app,
      env,
      { near, customers: [customer], restaurants: [restaurant], riders: [rider] },
      'READY',
    );
    const read = await request(app)
      .get(`/api/orders/${order.id}`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect([read.status, read.body.status]).toEqual([200, 'READY']);
  });

  it('limits sign-up and login together, but not reading the account', async () => {
    const limited = createApp({ env: { ...env, AUTH_RATE_LIMIT_PER_MINUTE: 2 }, prisma });
    const post = (path: string) => request(limited).post(`/api/auth/${path}`).send({});
    expect((await post('signup')).status).toBe(422);
    expect((await post('login')).status).toBe(422);
    for (const path of ['signup', 'login']) {
      const response = await post(path);
      expect([response.status, response.body.error.code]).toEqual([429, 'RATE_LIMITED']);
    }
    expect((await request(limited).get('/api/auth/me')).status).toBe(401);
  });

  it('never returns or logs a password, a hash or a token', { timeout: 30_000 }, async () => {
    const port = await getFreePort();
    const api = startDistProcess(
      'api.js',
      isolatedProcessEnv({
        PORT: String(port),
        LOG_LEVEL: 'trace',
        DATABASE_URL: database.url,
        DIRECT_URL: database.url,
        REDIS_URL: env.REDIS_URL,
        KAFKA_BROKERS: requireTestEnv('TOMATO_TEST_KAFKA_BROKERS'),
      }),
    );
    const email = newEmail();
    const secret = 'very-secret-password';
    let answers = '';
    const tokens: string[] = [];
    try {
      await waitForOutput(api, 'API process listening', 15_000);
      const send = async (path: string, body: string): Promise<number> => {
        const response = await fetch(`http://127.0.0.1:${port}/api/auth/${path}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body,
        });
        const text = await response.text();
        answers += text;
        const { token } = JSON.parse(text) as { token?: string };
        if (token) {
          tokens.push(token);
        }
        return response.status;
      };
      const account = { email, password: secret, role: 'CUSTOMER' };
      expect(await send('signup', JSON.stringify(account))).toBe(201);
      expect(await send('signup', JSON.stringify(account))).toBe(409);
      expect(await send('signup', JSON.stringify({ ...account, role: 'ADMIN' }))).toBe(422);
      expect(await send('signup', JSON.stringify(account).slice(0, -1))).toBe(400);
      expect(await send('login', JSON.stringify({ email, password: secret }))).toBe(200);
      expect(await send('login', JSON.stringify({ email, password: `${secret}!` }))).toBe(401);
      await prisma.$executeRawUnsafe('ALTER TABLE user_credentials RENAME TO hidden');
      try {
        expect(await send('signup', JSON.stringify({ ...account, email: newEmail() }))).toBe(500);
      } finally {
        await prisma.$executeRawUnsafe('ALTER TABLE hidden RENAME TO user_credentials');
      }
    } finally {
      api.child.kill('SIGTERM');
      await waitForExit(api.child, 15_000);
    }
    const { passwordHash } = await prisma.userCredential.findUniqueOrThrow({ where: { email } });
    const logs = api.stdout + api.stderr;
    expect(logs).toContain('/api/auth/signup');
    expect(tokens).toHaveLength(2);
    for (const text of [answers, logs]) {
      expect(text).not.toContain(secret);
      expect(text).not.toContain(passwordHash);
      expect(text).not.toMatch(/scrypt\$/);
    }
    for (const token of tokens) {
      expect(logs).not.toContain(token);
    }
  });
});
