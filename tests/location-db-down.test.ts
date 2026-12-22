import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { VALID_ENV } from './helpers/valid-env.js';

const unreachableDbUrl = 'postgres://user:pass@127.0.0.1:1/tomato';
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const riderId = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';

describe('rider location Postgres unavailable mapping', () => {
  const prisma = new PrismaClient({
    datasources: { db: { url: unreachableDbUrl } },
  });
  const redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
  const env = parseEnv({
    ...VALID_ENV,
    DATABASE_URL: unreachableDbUrl,
    DIRECT_URL: unreachableDbUrl,
    REDIS_URL: redisUrl,
  });
  const app = createApp({ env, prisma, redis });

  afterAll(async () => {
    await prisma.$disconnect();
    redis.disconnect();
  });

  it('returns 503 DEPENDENCY_UNAVAILABLE when Postgres cannot verify the rider', async () => {
    const token = await signAccessToken({ userId: riderId, role: 'RIDER' }, env, 3600);
    const response = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });

    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
  });
});
