import type { AddressInfo } from 'node:net';
import { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { WORKER_WAKE_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import {
  holdOrderLock,
  openDispatchFixture,
  sleep,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  createOrderUntil,
  postPing,
  postStatus,
  seedActors,
  waitFor,
  type SeededActors,
} from './helpers/integration.js';

/** G2-05 (R-02): the worker hears of every write, whatever becomes of the client. */
describe('worker wake-up after a request', () => {
  let fixture: DispatchFixture;
  let subscriber: Redis;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  let wakes = 0;

  beforeAll(async () => {
    fixture = await openDispatchFixture(2);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app);
    subscriber = fixture.redis.duplicate();
    subscriber.on('message', () => {
      wakes += 1;
    });
    await subscriber.subscribe(WORKER_WAKE_CHANNEL);
  }, 60_000);

  afterAll(async () => {
    subscriber?.disconnect();
    await fixture?.close();
  }, 30_000);

  beforeEach(() => {
    wakes = 0;
  });

  async function resetWakes(): Promise<void> {
    await sleep(200);
    wakes = 0;
  }

  it('is sent when the client gave up while the order was locked', async () => {
    const order = await createOrderUntil(app, fixture.env, actors, 'ACCEPTED');
    await resetWakes();
    const server = app.listen(0, '127.0.0.1');
    await waitFor('the server', async () => server.listening);
    const { port } = server.address() as AddressInfo;
    const lock = await holdOrderLock(fixture.prisma, order.id);
    try {
      await expect(
        fetch(`http://127.0.0.1:${port}/api/orders/${order.id}/status`, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${actors.restaurants[0]!.token}`,
          },
          body: JSON.stringify({ status: 'READY' }),
          signal: AbortSignal.timeout(500),
        }),
      ).rejects.toThrow();
      await sleep(200);
      expect(wakes).toBe(0);
    } finally {
      await lock.release();
    }
    await waitFor('the wake-up', async () => wakes > 0, 3000);
    const stored = await fixture.prisma.order.findUniqueOrThrow({ where: { id: order.id } });
    expect(stored.status).toBe('READY');
    await new Promise((resolve) => {
      server.close(resolve);
    });
  }, 30_000);

  it('is sent after a 503, which may hide a commit', async () => {
    const order = await createOrderUntil(app, fixture.env, actors, 'PAID');
    await resetWakes();
    const down = new PrismaClient({
      datasources: { db: { url: 'postgres://user:pass@127.0.0.1:1/tomato' } },
      log: [],
    });
    const failing = createApp({ env: fixture.env, prisma: down, redis: fixture.redis });
    const response = await postStatus(failing, actors.restaurants[0]!, order.id, 'ACCEPTED');
    expect(response.status).toBe(503);
    await waitFor('the wake-up', async () => wakes > 0, 3000);
    await down.$disconnect();
  });

  it('is not sent for a refused request or a location ping', async () => {
    const order = await createOrderUntil(app, fixture.env, actors, 'PLACED');
    await resetWakes();
    expect((await postStatus(app, actors.restaurants[0]!, order.id, 'READY')).status).toBe(409);
    expect((await postPing(app, actors.riders[0]!, actors.near)).status).toBe(200);
    await sleep(300);
    expect(wakes).toBe(0);
  });
});
