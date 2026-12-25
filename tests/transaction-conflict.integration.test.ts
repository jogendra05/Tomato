import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import {
  expectLoadsIntact,
  insertOfferedOrders,
  openDispatchFixture,
  readDeadlocks,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  createOrderUntil,
  postOffer,
  postStatus,
  seedActors,
  waitFor,
  type SeededActors,
} from './helpers/integration.js';

/** G2-18: transactions that PostgreSQL rolls back because of a conflict. */
describe('transaction conflicts in API requests', () => {
  let fixture: DispatchFixture;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;

  beforeAll(async () => {
    fixture = await openDispatchFixture(12);
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app, { riders: 1, capacity: 5 });
    // Sequence values survive a rollback, so the trigger can count attempts.
    for (const statement of [
      'CREATE SEQUENCE attempts',
      `CREATE FUNCTION fail_attempts() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         IF nextval('attempts') <= TG_ARGV[0]::int THEN
           RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
         END IF;
         RETURN NEW;
       END $$`,
    ]) {
      await fixture.prisma.$executeRawUnsafe(statement);
    }
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await fixture.prisma.$executeRawUnsafe('DROP TRIGGER IF EXISTS conflict ON offers');
    await fixture.prisma.$executeRawUnsafe('DROP TRIGGER IF EXISTS conflict ON orders');
    await fixture.prisma.$executeRawUnsafe('ALTER SEQUENCE attempts RESTART');
  });

  async function failFirst(table: 'offers' | 'orders', count: number): Promise<void> {
    await fixture.prisma.$executeRawUnsafe(
      `CREATE TRIGGER conflict BEFORE UPDATE ON ${table} FOR EACH ROW EXECUTE FUNCTION fail_attempts(${count})`,
    );
  }

  async function attempts(): Promise<number> {
    const rows = await fixture.prisma.$queryRaw<Array<{ used: number }>>`
      SELECT last_value::int AS used FROM attempts
    `;
    return rows[0]!.used;
  }

  async function pendingOffer() {
    const [row] = await insertOfferedOrders(fixture.prisma, actors, [actors.riders[0]!.id], {
      status: 'PENDING',
    });
    return row!;
  }

  const readOffer = (id: string) => fixture.prisma.offer.findUniqueOrThrow({ where: { id } });

  it.each([
    ['accept', 'ACCEPTED'],
    ['reject', 'REJECTED'],
  ] as const)('repeats %s after two deadlocks and applies it once', async (action, status) => {
    const { offerId, orderId } = await pendingOffer();
    await failFirst('offers', 2);
    const response = await postOffer(app, actors.riders[0]!, offerId, action);
    expect(response.status).toBe(200);
    expect(await attempts()).toBe(3);
    expect((await readOffer(offerId)).status).toBe(status);
    expect(await fixture.prisma.orderEvent.count({ where: { orderId } })).toBe(1);
    await expectLoadsIntact(fixture.prisma);
  });

  it('answers 503 after three deadlocks and changes nothing', async () => {
    const { offerId, orderId } = await pendingOffer();
    await failFirst('offers', 1000);
    const response = await postOffer(app, actors.riders[0]!, offerId, 'accept');
    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
    expect(await attempts()).toBe(3);
    expect((await readOffer(offerId)).status).toBe('PENDING');
    expect(await fixture.prisma.orderEvent.count({ where: { orderId } })).toBe(0);
    await expectLoadsIntact(fixture.prisma);
  });

  it('repeats an order status change', async () => {
    const order = await createOrderUntil(app, fixture.env, actors, 'PAID');
    await failFirst('orders', 2);
    expect((await postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED')).status).toBe(200);
    expect(await attempts()).toBe(3);
    const events = await fixture.prisma.orderEvent.findMany({
      where: { orderId: order.id, eventType: 'order.accepted' },
    });
    expect(events).toHaveLength(1);
  });

  it('survives a real deadlock with a transaction that locks in the wrong order', async () => {
    const { offerId, orderId, riderId } = await pendingOffer();
    const before = await readDeadlocks(fixture.prisma);
    let holdsRider = false;
    const rival = fixture.prisma.$transaction(
      async (tx) => {
        // The rival waits longer before it checks for a deadlock, so the request is the victim.
        await tx.$executeRawUnsafe("SET LOCAL deadlock_timeout = '20s'");
        await tx.$queryRaw`SELECT 1 FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
        holdsRider = true;
        await waitFor('the request to wait for the rider', async () => {
          const rows = await fixture.prisma.$queryRaw<Array<{ waiting: number }>>`
            SELECT COUNT(*)::int AS waiting FROM pg_stat_activity
            WHERE datname = current_database() AND wait_event_type = 'Lock'
          `;
          return rows[0]!.waiting > 0;
        });
        await tx.$queryRaw`SELECT 1 FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`;
      },
      { timeout: 20_000 },
    );
    await waitFor('the rival to hold the rider', async () => holdsRider);
    const response = await postOffer(app, actors.riders[0]!, offerId, 'accept');
    await rival;
    expect(response.status).toBe(200);
    expect((await readOffer(offerId)).status).toBe('ACCEPTED');
    expect(await readDeadlocks(fixture.prisma)).toBe(before + 1);
    await expectLoadsIntact(fixture.prisma);
  }, 40_000);
});
