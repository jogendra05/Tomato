import { type Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { disconnectRedis, getRedisClient } from '../src/infrastructure/redis/client.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import {
  insertReadyOrders,
  openDispatchFixture,
  sleep,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { postPing, seedActors, type SeededActors } from './helpers/integration.js';

const FREEZE_MS = 6000;

/** G2-08: a frozen Redis keeps its sockets open and never answers. */
describe('frozen Redis', () => {
  let fixture: DispatchFixture;
  let redis: Redis;
  let actors: SeededActors;
  let app: ReturnType<typeof createApp>;

  beforeAll(async () => {
    fixture = await openDispatchFixture(8);
    redis = getRedisClient(fixture.redisUrl);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis });
    actors = await seedActors(app);
  }, 60_000);

  afterAll(async () => {
    await disconnectRedis();
    await fixture?.close();
  }, 30_000);

  it('answers 503 and stores a dispatch retry within seconds, then recovers', async () => {
    const rider = actors.riders[0]!;
    const [orderId] = await insertReadyOrders(fixture.prisma, actors, 1);
    expect((await postPing(app, rider, actors.near, 1)).status).toBe(200);

    // Every client is frozen, including this one, and the server resumes by itself.
    await fixture.redis.call('CLIENT', 'PAUSE', String(FREEZE_MS), 'ALL');
    const started = Date.now();
    const dispatch = handleDispatchRequested({
      prisma: fixture.prisma,
      redis,
      env: fixture.env,
      orderId: orderId!,
    }).then(() => Date.now() - started);
    const refused = await postPing(app, rider, actors.near, 2);
    expect(refused.status).toBe(503);
    expect(refused.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
    expect(Date.now() - started).toBeLessThan(4000);
    expect(await dispatch).toBeLessThan(4500);
    expect(await fixture.prisma.outboxEvent.count({ where: { aggregateId: orderId } })).toBe(1);
    expect(await fixture.prisma.order.findUniqueOrThrow({ where: { id: orderId } })).toMatchObject({
      dispatchStatus: 'WAITING_FOR_RIDER',
      dispatchAttemptCount: 0,
    });

    await sleep(Math.max(0, started + FREEZE_MS + 500 - Date.now()));
    expect((await postPing(app, rider, actors.near, 3)).status).toBe(200);
    await handleDispatchRequested({
      prisma: fixture.prisma,
      redis,
      env: fixture.env,
      orderId: orderId!,
    });
    expect(await fixture.prisma.offer.count({ where: { orderId, riderId: rider.id } })).toBe(1);
  }, 30_000);
});
