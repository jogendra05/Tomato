import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { cp, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import {
  createOrderUntil,
  integrationEnv,
  requireTestEnv,
  seedActors,
} from './helpers/integration.js';
import { repoRoot } from './helpers/process.js';

const run = promisify(execFile);
const MIGRATION = '20261227100000_user_credentials';
const TABLES = [
  'users',
  'customers',
  'restaurants',
  'riders',
  'menu_items',
  'orders',
  'order_items',
  'payments',
  'outbox_events',
];

describe('migration that adds credentials', () => {
  const name = `tomato_t_${randomUUID().replaceAll('-', '')}`;
  let admin: PrismaClient;
  let prisma: PrismaClient;
  let url: string;
  let directory: string;

  beforeAll(async () => {
    const target = new URL(requireTestEnv('TOMATO_TEST_DATABASE_URL'));
    admin = new PrismaClient({ datasources: { db: { url: target.toString() } } });
    await admin.$executeRawUnsafe(`CREATE DATABASE "${name}"`);
    target.pathname = `/${name}`;
    url = target.toString();
    prisma = new PrismaClient({ datasources: { db: { url } } });

    directory = await mkdtemp(path.join(tmpdir(), 'tomato-migrations-'));
    await cp(path.join(repoRoot, 'prisma'), directory, { recursive: true });
    await rm(path.join(directory, 'migrations', MIGRATION), { recursive: true });
  });

  afterAll(async () => {
    await prisma?.$disconnect();
    await admin?.$executeRawUnsafe(`DROP DATABASE IF EXISTS "${name}" WITH (FORCE)`);
    await admin?.$disconnect();
    if (directory) {
      await rm(directory, { recursive: true, force: true });
    }
  });

  const migrate = (schema: string) =>
    run(
      process.execPath,
      [
        path.join(repoRoot, 'node_modules/prisma/build/index.js'),
        ...['migrate', 'deploy', '--schema', schema],
      ],
      { cwd: repoRoot, env: { ...process.env, DATABASE_URL: url, DIRECT_URL: url } },
    );

  const contents = async () =>
    Object.fromEntries(
      await Promise.all(
        TABLES.map(async (table) => [
          table,
          await prisma.$queryRawUnsafe(`SELECT to_jsonb(t) AS row FROM "${table}" t ORDER BY 1`),
        ]),
      ),
    ) as Record<string, unknown[]>;

  it('keeps old data and tokens, and allows sign-up afterwards', { timeout: 60_000 }, async () => {
    await migrate(path.join(directory, 'schema.prisma'));
    const env = integrationEnv(url);
    const app = createApp({ env, prisma });
    const actors = await seedActors(app, { riders: 3 });
    const order = await createOrderUntil(app, env, actors, 'READY');
    const before = await contents();
    expect(TABLES.filter((table) => before[table]!.length === 0)).toEqual([]);
    const [table] = await prisma.$queryRaw<Array<{ name: string | null }>>`
      SELECT to_regclass('user_credentials')::text AS name`;
    expect(table).toEqual({ name: null });

    await migrate(path.join(repoRoot, 'prisma/schema.prisma'));
    expect(await contents()).toEqual(before);

    const customer = `Bearer ${actors.customers[0]!.token}`;
    const read = await request(app).get(`/api/orders/${order.id}`).set('Authorization', customer);
    expect([read.status, read.body.status]).toEqual([200, 'READY']);
    const me = await request(app).get('/api/auth/me').set('Authorization', customer);
    expect(me.body.user).toMatchObject({ id: actors.customers[0]!.id, email: null });

    const account = { email: 'new@tomato.test', password: 'secret1' };
    const created = await request(app)
      .post('/api/auth/signup')
      .send({ ...account, role: 'CUSTOMER' });
    expect(created.status).toBe(201);
    expect((await request(app).post('/api/auth/login').send(account)).status).toBe(200);
  });
});
