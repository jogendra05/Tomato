import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const describeIntegration = databaseUrl ? describe : describe.skip;
const unreachableRedisUrl = 'redis://127.0.0.1:1';

describeIntegration('rider location Redis unavailable mapping', () => {
  let prisma: PrismaClient;
  let redis: Redis;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(unreachableRedisUrl, {
      maxRetriesPerRequest: 1,
      lazyConnect: true,
      enableOfflineQueue: false,
      connectTimeout: 500,
      retryStrategy: () => null,
    });
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    redis.disconnect();
  });

  it('returns 503 when Redis cannot store the ping', async () => {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: unreachableRedisUrl,
      EVAL_ACTORS_ENABLED: 'true',
    });
    const app = createApp({ env, prisma, redis });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 0,
        customers: 0,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    expect(actors.status).toBe(200);

    const riderId = actors.body.riders[0].id as string;
    const token = actors.body.riders[0].token as string;
    const response = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });

    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
  });
});
