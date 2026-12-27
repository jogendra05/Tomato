import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import { lstat, mkdtemp, readdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import {
  createTempDatabase,
  integrationEnv,
  requireTestEnv,
  type TempDatabase,
} from './helpers/integration.js';
import { DUMMY_PROCESS_ENV, isolatedProcessEnv, repoRoot } from './helpers/process.js';

const entry = path.join(repoRoot, 'dist/cli/create-admin.js');

type CliResult = { code: number | null; stdout: string; stderr: string };

/** The only supported way to create an admin. */
// Each test starts several Node processes, which takes over 5s on a slow machine.
describe('create-admin CLI', { timeout: 30_000 }, () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let directory: string;
  let tokenFile: string;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
    directory = await mkdtemp(path.join(tmpdir(), 'tomato-admin-'));
  }, 60_000);

  afterAll(async () => {
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
    if (directory) {
      await rm(directory, { recursive: true, force: true });
    }
  }, 30_000);

  beforeEach(async () => {
    for (const name of await readdir(directory)) {
      await rm(path.join(directory, name), { force: true });
    }
    tokenFile = path.join(directory, 'admin.token');
  });

  async function cli(args: string[], env: NodeJS.ProcessEnv = {}): Promise<CliResult> {
    if (!existsSync(entry)) {
      throw new Error('dist/cli/create-admin.js is missing; run npm run build before this test');
    }
    const result = await new Promise<CliResult>((resolve) => {
      const child = execFile(
        process.execPath,
        [entry, ...args],
        {
          cwd: repoRoot,
          env: isolatedProcessEnv({
            DATABASE_URL: database.url,
            LOG_LEVEL: 'trace',
            ...env,
          }),
        },
        (_error, stdout, stderr) => {
          resolve({ code: child.exitCode, stdout, stderr });
        },
      );
    });
    const output = result.stdout + result.stderr;
    expect(output).not.toMatch(/eyJ[\w-]+\./);
    expect(output).not.toContain(DUMMY_PROCESS_ENV.JWT_SECRET);
    expect(output).not.toMatch(/postgres(ql)?:\/\//);
    return result;
  }

  const adminCount = () => prisma.user.count({ where: { role: 'ADMIN' } });

  async function delaysStatus(token: string): Promise<number> {
    const app = createApp({ env: integrationEnv(database.url), prisma, redis });
    const response = await request(app)
      .get('/api/ops/delays')
      .set('Authorization', `Bearer ${token}`);
    return response.status;
  }

  it('creates an admin and writes a working token to a private file', async () => {
    const before = await adminCount();
    const result = await cli(['--token-file', tokenFile]);
    expect(result).toMatchObject({ code: 0, stderr: '' });
    expect(await adminCount()).toBe(before + 1);

    const summary = JSON.parse(result.stdout) as Record<string, unknown>;
    expect(summary).toMatchObject({ created: true, token_file: tokenFile });
    expect((await stat(tokenFile)).mode & 0o777).toBe(0o600);

    const token = (await readFile(tokenFile, 'utf8')).trim();
    expect(result.stdout).not.toContain(token);
    expect(await delaysStatus(token)).toBe(200);
  });

  it('issues a new token for an existing admin without creating another', async () => {
    const admin = await prisma.user.create({ data: { role: 'ADMIN' } });
    const before = await adminCount();
    const result = await cli(['--token-file', tokenFile, '--user-id', admin.id]);
    expect(result.code).toBe(0);
    expect(JSON.parse(result.stdout)).toMatchObject({ admin_id: admin.id, created: false });
    expect(await adminCount()).toBe(before);
    expect(await delaysStatus((await readFile(tokenFile, 'utf8')).trim())).toBe(200);
  });

  it('refuses an existing file or symlink and leaves it untouched', async () => {
    const before = await adminCount();
    await writeFile(tokenFile, 'keep me');
    expect((await cli(['--token-file', tokenFile])).code).toBe(1);
    expect(await readFile(tokenFile, 'utf8')).toBe('keep me');

    for (const target of [tokenFile, path.join(directory, 'missing-target')]) {
      const link = path.join(directory, `link-${path.basename(target)}`);
      await symlink(target, link);
      const result = await cli(['--token-file', link]);
      expect(result.code).toBe(1);
      expect(result.stderr).toContain('already exists');
      expect((await lstat(link)).isSymbolicLink()).toBe(true);
    }
    expect(existsSync(path.join(directory, 'missing-target'))).toBe(false);
    expect(await readFile(tokenFile, 'utf8')).toBe('keep me');
    expect(await adminCount()).toBe(before);
  });

  it('leaves no file when the database is unreachable and no admin when the path is bad', async () => {
    const unreachable = 'postgres://someone:hunter2@127.0.0.1:1/tomato';
    const failed = await cli(['--token-file', tokenFile], { DATABASE_URL: unreachable });
    expect(failed.code).toBe(1);
    expect(failed.stderr).not.toContain('hunter2');
    expect(existsSync(tokenFile)).toBe(false);

    const before = await adminCount();
    expect((await cli(['--token-file', path.join(directory, 'nope', 'admin')])).code).toBe(1);
    expect(await adminCount()).toBe(before);
  });

  it('refuses unusable --user-id values', async () => {
    const customer = await prisma.user.create({ data: { role: 'CUSTOMER' } });
    const inactive = await prisma.user.create({ data: { role: 'ADMIN', isActive: false } });
    const before = await prisma.user.count();
    for (const id of [customer.id, inactive.id, '7f1f6d2e-94a5-4b3e-8a55-0d6c2f6b9a10', 'nope']) {
      const result = await cli(['--token-file', tokenFile, '--user-id', id]);
      expect([id, result.code]).toEqual([id, 1]);
      expect(existsSync(tokenFile)).toBe(false);
    }
    expect(await prisma.user.count()).toBe(before);
    const reloaded = await prisma.user.findUniqueOrThrow({ where: { id: customer.id } });
    expect(reloaded.role).toBe('CUSTOMER');
  });

  it('rejects bad arguments and placeholder secrets, and prints help', async () => {
    const before = await adminCount();
    for (const args of [[], ['--token-file'], ['--token-file', tokenFile, '--bogus'], ['extra']]) {
      const result = await cli(args);
      expect(result.code).toBe(1);
      expect(result.stderr).toContain('Usage: create-admin');
    }
    const placeholder = await cli(['--token-file', tokenFile], { NODE_ENV: 'production' });
    expect(placeholder.code).toBe(1);
    expect(placeholder.stderr).toContain('JWT_SECRET');
    expect((await cli(['--help'])).code).toBe(0);
    expect(existsSync(tokenFile)).toBe(false);
    expect(await adminCount()).toBe(before);
  });

  it('cannot be reached over HTTP, even through the evaluator hook', async () => {
    const before = await adminCount();
    const app = createApp({ env: integrationEnv(database.url), prisma, redis });
    const actors = {
      riders: 1,
      restaurants: 1,
      customers: 1,
      near: { lat: 1, lng: 1 },
      rider_capacity: 1,
    };
    for (const extra of [{ admins: 1 }, { role: 'ADMIN' }]) {
      const response = await request(app)
        .post('/api/eval/actors')
        .send({ ...actors, ...extra });
      // The extra field is ignored. It never creates an administrator.
      expect(Object.keys(response.body).sort()).toEqual(['customers', 'restaurants', 'riders']);
      expect(await adminCount()).toBe(before);
    }
    const created = await request(app).post('/api/eval/actors').send(actors);
    expect(created.status).toBe(200);
    expect(Object.keys(created.body).sort()).toEqual(['customers', 'restaurants', 'riders']);
    for (const actor of [...created.body.riders, ...created.body.customers]) {
      expect(await delaysStatus(actor.token)).toBe(403);
    }
    expect(await adminCount()).toBe(before);
  });
});
