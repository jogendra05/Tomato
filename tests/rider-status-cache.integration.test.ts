import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import {
  createCountingPrisma,
  insertReadyOrders,
  openDispatchFixture,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { postPing, seedActors } from './helpers/integration.js';

/** G2-05: an optional cache saves one statement per ping, but never makes a rider eligible. */
describe('rider status cache', () => {
  let fixture: DispatchFixture;
  let counting: ReturnType<typeof createCountingPrisma>;

  beforeAll(async () => {
    fixture = await openDispatchFixture(15);
    counting = createCountingPrisma(fixture.databaseUrl);
  }, 60_000);

  afterAll(async () => {
    await counting?.prisma.$disconnect();
    await fixture?.close();
  }, 30_000);

  async function pingThenDeactivate(cacheSeconds: number) {
    const { prisma, redis } = fixture;
    const env = { ...fixture.env, RIDER_STATUS_CACHE_SECONDS: cacheSeconds };
    const app = createApp({ env, prisma: counting.prisma, redis });
    const actors = await seedActors(app);
    const rider = actors.riders[0]!;
    counting.reset();
    for (let sequence = 1; sequence <= 5; sequence += 1) {
      expect((await postPing(app, rider, actors.near, sequence)).status).toBe(200);
    }
    const statements = counting.statements();
    await prisma.user.update({ where: { id: rider.id }, data: { isActive: false } });
    const { status } = await postPing(app, rider, actors.near, 6);
    const [orderId] = await insertReadyOrders(prisma, actors, 1);
    await handleDispatchRequested({ prisma, redis, env, orderId: orderId! });
    return { statements, status, offers: await prisma.offer.count({ where: { orderId } }) };
  }

  it('is off by default, so a deactivated rider is refused at once', async () => {
    expect(fixture.env.RIDER_STATUS_CACHE_SECONDS).toBe(0);
    const result = await pingThenDeactivate(0);
    expect(result).toMatchObject({ status: 404, offers: 0 });
    expect(result.statements).toBeGreaterThanOrEqual(5);
  });

  it('checks the account once per period, and dispatch still ignores a deactivated rider', async () => {
    const result = await pingThenDeactivate(60);
    expect(result).toMatchObject({ status: 200, offers: 0 });
    expect(result.statements).toBeLessThanOrEqual(2);
  });
});
