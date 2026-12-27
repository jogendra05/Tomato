import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import {
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_KEY,
  TRACKING_EVENTS_CHANNEL,
  riderLocationKey,
} from '../src/infrastructure/redis/location-keys.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const redisUrl = process.env.TOMATO_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379';
const describeIntegration = databaseUrl ? describe : describe.skip;

describeIntegration('M4 rider location gaps', () => {
  let prisma: PrismaClient;
  let redis: Redis;
  const createdRiderIds: string[] = [];

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    redis = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await prisma.$connect();
    await redis.connect();
  });

  afterAll(async () => {
    if (createdRiderIds.length > 0) {
      await redis.zrem(RIDER_GEO_KEY, ...createdRiderIds);
      await redis.zrem(RIDER_LAST_SEEN_KEY, ...createdRiderIds);
      await redis.del(...createdRiderIds.map((riderId) => riderLocationKey(riderId)));
    }
    await prisma.$disconnect();
    redis.disconnect();
  });

  async function seedRider() {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      REDIS_URL: redisUrl,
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
    createdRiderIds.push(riderId);
    return { app, riderId, token: actors.body.riders[0].token as string };
  }

  it('returns ISO received_at from Redis time and stores last_seen', async () => {
    const { app, riderId, token } = await seedRider();
    const before = Date.now();
    const response = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 1 });
    const after = Date.now();

    expect(response.status).toBe(200);
    expect(response.body.accepted).toBe(true);
    expect(response.body.sequence).toBe(1);
    expect(response.body.received_at).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    const receivedAtMs = Date.parse(response.body.received_at as string);
    expect(receivedAtMs).toBeGreaterThanOrEqual(before - 2000);
    expect(receivedAtMs).toBeLessThanOrEqual(after + 2000);

    const lastSeen = Number(await redis.zscore(RIDER_LAST_SEEN_KEY, riderId));
    expect(lastSeen).toBeGreaterThanOrEqual(before - 2000);
    expect(lastSeen).toBeLessThanOrEqual(after + 2000);
  });

  it('does not publish or overwrite when a delayed ping is rejected', async () => {
    const { app, riderId, token } = await seedRider();
    const subscriber = new Redis(redisUrl, { maxRetriesPerRequest: 1, lazyConnect: true });
    await subscriber.connect();
    const messages: Array<{ rider_id?: string; sequence?: number }> = [];
    subscriber.on('message', (_channel, payload) => {
      try {
        messages.push(JSON.parse(payload) as { rider_id?: string; sequence?: number });
      } catch {
        // Ignore unrelated payloads on the shared tracking channel.
      }
    });
    await subscriber.subscribe(TRACKING_EVENTS_CHANNEL);

    const first = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777, sequence: 5 });
    expect(first.status).toBe(200);

    await new Promise((resolve) => {
      setTimeout(resolve, 100);
    });
    const publishedAfterAccept = messages.filter((message) => message.rider_id === riderId);
    expect(publishedAfterAccept.length).toBeGreaterThanOrEqual(1);
    expect(publishedAfterAccept.some((message) => message.sequence === 5)).toBe(true);

    const delayed = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 18.5, lng: 72.1, sequence: 4 });
    expect(delayed.status).toBe(409);
    expect(delayed.body.error.code).toBe('STALE_LOCATION_UPDATE');

    await new Promise((resolve) => {
      setTimeout(resolve, 150);
    });
    const publishedAfterStale = messages.filter((message) => message.rider_id === riderId);
    expect(publishedAfterStale.length).toBe(publishedAfterAccept.length);
    expect(publishedAfterStale.some((message) => message.sequence === 4)).toBe(false);

    const stored = await redis.hgetall(riderLocationKey(riderId));
    expect(stored.sequence).toBe('5');
    expect(Number(stored.lat)).toBeCloseTo(19.076);
    expect(Number(stored.lng)).toBeCloseTo(72.8777);

    await subscriber.unsubscribe(TRACKING_EVENTS_CHANNEL);
    subscriber.disconnect();
  });

  it('keeps the highest concurrent sequence and rejects invalid HTTP payloads', async () => {
    const { app, riderId, token } = await seedRider();

    const [lower, higher] = await Promise.all([
      request(app)
        .post(`/api/riders/${riderId}/location`)
        .set('Authorization', `Bearer ${token}`)
        .send({ lat: 19.01, lng: 72.81, sequence: 20 }),
      request(app)
        .post(`/api/riders/${riderId}/location`)
        .set('Authorization', `Bearer ${token}`)
        .send({ lat: 19.02, lng: 72.82, sequence: 21 }),
    ]);

    expect([lower.status, higher.status].every((status) => status === 200 || status === 409)).toBe(
      true,
    );
    expect(higher.status).toBe(200);

    const stored = await redis.hgetall(riderLocationKey(riderId));
    expect(stored.sequence).toBe('21');
    expect(Number(stored.lat)).toBeCloseTo(19.02);
    expect(Number(stored.lng)).toBeCloseTo(72.82);

    const withoutSequence = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: 72.8777 });
    expect(withoutSequence.status).toBe(200);
    expect(withoutSequence.body.sequence).toBe(22);

    const badLng = await request(app)
      .post(`/api/riders/${riderId}/location`)
      .set('Authorization', `Bearer ${token}`)
      .send({ lat: 19.076, lng: -181, sequence: 23 });
    expect(badLng.status).toBe(422);
  });
});
