import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { createTempDatabase, integrationEnv, type TempDatabase } from './helpers/integration.js';
import { isolatedProcessEnv, repoRoot } from './helpers/process.js';

const entry = path.join(repoRoot, 'dist/cli/seed-demo.js');
const PASSWORD = 'tomato123';

type Seeded = { email: string; role: string; id: string; created: boolean };

describe('seed-demo CLI', { timeout: 30_000 }, () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let app: Express;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    app = createApp({ env: integrationEnv(database.url), prisma });
  }, 60_000);

  afterAll(async () => {
    await prisma?.$disconnect();
    await database?.drop();
  }, 30_000);

  async function cli(
    args: string[] = [],
    env: NodeJS.ProcessEnv = {},
  ): Promise<{ code: number | null; stdout: string; stderr: string }> {
    if (!existsSync(entry)) {
      throw new Error('dist/cli/seed-demo.js is missing; run npm run build before this test');
    }
    return await new Promise((resolve) => {
      const child = execFile(
        process.execPath,
        [entry, ...args],
        {
          cwd: repoRoot,
          env: isolatedProcessEnv({
            DATABASE_URL: database.url,
            DIRECT_URL: database.url,
            LOG_LEVEL: 'trace',
            ...env,
          }),
        },
        (_error, stdout, stderr) => resolve({ code: child.exitCode, stdout, stderr }),
      );
    });
  }

  async function seed(): Promise<Seeded[]> {
    const result = await cli();
    expect(result).toMatchObject({ code: 0, stderr: '' });
    expect(result.stdout).not.toMatch(/eyJ[\w-]+\.|scrypt\$|tomato123/);
    return (JSON.parse(result.stdout) as { accounts: Seeded[] }).accounts;
  }

  const logIn = (email: string, password = PASSWORD) =>
    request(app).post('/api/auth/login').send({ email, password });

  it('creates the accounts once and resets them when repeated', async () => {
    const first = await seed();
    expect(first.map(({ email, role, created }) => [email, role, created])).toEqual([
      ['admin@tomato.test', 'ADMIN', true],
      ['customer@tomato.test', 'CUSTOMER', true],
      ['restaurant@tomato.test', 'RESTAURANT', true],
      ['rider@tomato.test', 'RIDER', true],
    ]);
    const [admin, , restaurant, rider] = first;
    const place = { lat: 19.076, lng: 72.8777 };
    const readRestaurant = () =>
      prisma.restaurant.findUniqueOrThrow({
        where: { userId: restaurant!.id },
        include: { menuItems: true },
      });
    expect(await readRestaurant()).toMatchObject(place);
    expect(await prisma.rider.findUniqueOrThrow({ where: { userId: rider!.id } })).toMatchObject({
      capacity: 2,
    });
    const session = await logIn('admin@tomato.test');
    expect(session.body.user).toMatchObject({ id: admin!.id, role: 'ADMIN' });

    await prisma.user.updateMany({ data: { isActive: false } });
    await prisma.userCredential.updateMany({ data: { passwordHash: 'scrypt$1$1$1$eA==$eA==' } });
    await prisma.restaurant.updateMany({ data: { lat: 0, lng: 0, isActive: false } });
    await prisma.rider.updateMany({ data: { capacity: 9, isActive: false } });
    const second = await seed();
    expect(second).toEqual(first.map((account) => ({ ...account, created: false })));
    expect(await prisma.user.count()).toBe(4);
    const reset = await readRestaurant();
    expect(reset).toMatchObject({ ...place, isActive: true });
    expect(reset.menuItems).toHaveLength(2);
    expect(await prisma.rider.findUniqueOrThrow({ where: { userId: rider!.id } })).toMatchObject({
      capacity: 2,
      isActive: true,
    });
    for (const { email } of first) {
      expect((await logIn(email)).status).toBe(200);
    }
  });

  it('never makes an account that somebody signed up an admin', async () => {
    const email = 'admin@tomato.test';
    await prisma.userCredential.delete({ where: { email } });
    const taken = await request(app)
      .post('/api/auth/signup')
      .send({ email, password: 'mine-first', role: 'CUSTOMER' });
    expect(taken.status).toBe(201);

    const admin = (await seed()).find((account) => account.email === email)!;
    expect(admin.created).toBe(true);
    expect(admin.id).not.toBe(taken.body.user.id);
    const old = await prisma.user.findUniqueOrThrow({ where: { id: taken.body.user.id } });
    expect(old.role).toBe('CUSTOMER');
    expect((await logIn(email, 'mine-first')).status).toBe(401);
    expect((await logIn(email)).body.user.role).toBe('ADMIN');
  });

  it('rejects arguments, prints help and hides the database address on failure', async () => {
    expect((await cli(['--bogus'])).stderr).toContain('Usage: seed-demo');
    expect(await cli(['--help'])).toMatchObject({ code: 0, stderr: '' });
    const failed = await cli([], { DATABASE_URL: 'postgres://someone:hunter2@127.0.0.1:1/tomato' });
    expect(failed.code).toBe(1);
    expect(failed.stderr).not.toContain('hunter2');
  });
});
