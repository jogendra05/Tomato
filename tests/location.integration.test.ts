import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const describeIntegration = databaseUrl ? describe : describe.skip;

describeIntegration('rider location integration', () => {
  let prisma: PrismaClient;
  let redis: Redis;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
    redis.disconnect();
  });

  async function seedRider() {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      REDIS_URL: redisUrl,
      EVAL_ACTORS_ENABLED: 'true',
    });
    const app = createApp({ env, prisma, redis });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 2,
        restaurants: 0,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    expect(actors.status).toBe(200);
    return { app, actors: actors.body };
  }

  it('accepts a fresh ping and rejects stale or duplicate sequences without moving GEO backwards', async () => {
    const { app, actors } = await seedRider();
    const riderId = actors.riders[0].id as string;
    const token = actors.riders[0].token as string;

    const first = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 10 });
    expect(first.status).toBe(200);
    expect(first.body).toEqual({
      accepted: true,
      received_at: expect.any(String),
      sequence: 10,
    });

    const duplicate = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.1, lng: 72.9, sequence: 10 });
    expect(duplicate.status).toBe(409);
    expect(duplicate.body.error.code).toBe('STALE_LOCATION_UPDATE');

    const delayed = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 18.9, lng: 72.8, sequence: 9 });
    expect(delayed.status).toBe(409);
    expect(delayed.body.error.code).toBe('STALE_LOCATION_UPDATE');

    const stored = await redis.hgetall(riderLocationKey(riderId));
    expect(stored.sequence).toBe('10');
    expect(Number(stored.lat)).toBeCloseTo(19.076);
    expect(Number(stored.lng)).toBeCloseTo(72.8777);

    const position = await redis.geopos(RIDER_GEO_KEY, riderId);
    expect(position[0]).not.toBeNull();
    expect(Number(position[0]?.[1])).toBeCloseTo(19.076, 3);
    expect(Number(position[0]?.[0])).toBeCloseTo(72.8777, 3);

    const lastSeen = await redis.zscore(RIDER_LAST_SEEN_KEY, riderId);
    expect(lastSeen).not.toBeNull();
  });

  it('rejects another rider token, customer tokens, and invalid payloads', async () => {
    const { app, actors } = await seedRider();
    const riderId = actors.riders[0].id as string;
    const otherToken = actors.riders[1].token as string;
    const customerToken = actors.customers[0].token as string;
    const riderToken = actors.riders[0].token as string;

    const foreign = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${otherToken}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });
    expect(foreign.status).toBe(403);

    const customer = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${customerToken}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });
    expect(customer.status).toBe(403);

    const invalid = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${riderToken}`)
      .send({ lat: 120, lng: 72.8777, sequence: 1 });
    expect(invalid.status).toBe(422);

    const missingAuth = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });
    expect(missingAuth.status).toBe(401);
  });
});
