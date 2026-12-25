import { randomUUID } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { WORKER_WAKE_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import {
  domainEvent,
  expectLoadsIntact,
  insertOfferedOrders,
  openDispatchFixture,
  pingRiders,
  sleep,
  type DispatchFixture,
} from './helpers/dispatch.js';
import {
  createOrderUntil,
  requireTestEnv,
  seedActors,
  waitFor,
  type SeededActors,
} from './helpers/integration.js';
import {
  isAlive,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';

const ACTIVE = 'Outbox relay, dispatch, and tracking are active';

/** G2-05, G2-06 and G2-11, with the built worker process. */
describe('worker background loops', () => {
  let fixture: DispatchFixture;
  let observer: PrismaClient;
  let actors: SeededActors;
  let app: ReturnType<typeof createApp>;
  const workers: ProcessHandle[] = [];

  beforeAll(async () => {
    fixture = await openDispatchFixture(6);
    observer = new PrismaClient({
      datasources: { db: { url: requireTestEnv('TOMATO_TEST_DATABASE_URL') } },
    });
    app = createApp({ env: fixture.env, prisma: fixture.prisma, redis: fixture.redis });
    actors = await seedActors(app, { riders: 2 });
  }, 60_000);

  afterAll(async () => {
    for (const worker of workers) {
      if (isAlive(worker.child)) {
        worker.child.kill('SIGKILL');
        await waitForExit(worker.child, 5000);
      }
    }
    await observer?.$disconnect();
    await fixture?.close();
  }, 30_000);

  function startWorker(env: NodeJS.ProcessEnv = {}): ProcessHandle {
    const worker = startDistProcess(
      'worker.js',
      isolatedProcessEnv({
        DATABASE_URL: fixture.databaseUrl,
        DIRECT_URL: fixture.databaseUrl,
        REDIS_URL: fixture.redisUrl,
        KAFKA_BROKERS: requireTestEnv('TOMATO_TEST_KAFKA_BROKERS'),
        ...env,
      }),
    );
    workers.push(worker);
    return worker;
  }

  async function stopWorker(worker: ProcessHandle): Promise<void> {
    worker.child.kill('SIGTERM');
    expect((await waitForExit(worker.child, 15_000)).code).toBe(0);
  }

  /** Counted from another database, so that looking does not add to the number. */
  async function readTransactions(): Promise<number> {
    const name = new URL(fixture.databaseUrl).pathname.slice(1);
    const rows = await observer.$queryRaw<Array<{ total: number }>>`
      SELECT (xact_commit + xact_rollback)::int AS total
      FROM pg_stat_database WHERE datname = ${name}
    `;
    return rows[0]!.total;
  }

  async function insertEvent(availableAt: Date): Promise<string> {
    const id = randomUUID();
    const aggregateId = randomUUID();
    await fixture.prisma.outboxEvent.create({
      data: {
        id,
        aggregateId,
        eventType: 'order.accepted',
        availableAt,
        payload: JSON.parse(domainEvent(aggregateId, 'order.accepted', { eventId: id })) as object,
      },
    });
    return id;
  }

  const wake = () => fixture.redis.publish(WORKER_WAKE_CHANNEL, '1');
  const publishedAt = async (id: string) =>
    (await fixture.prisma.outboxEvent.findUniqueOrThrow({ where: { id } })).publishedAt ??
    undefined;

  it('expires an overdue offer and frees the rider although Kafka is unreachable', async () => {
    const [row] = await insertOfferedOrders(fixture.prisma, actors, [actors.riders[0]!.id], {
      status: 'PENDING',
      expiresInMs: -1000,
    });
    const worker = startWorker({ KAFKA_BROKERS: '127.0.0.1:1' });
    await waitFor(
      'the offer to expire',
      async () =>
        (await fixture.prisma.offer.findUniqueOrThrow({ where: { id: row!.offerId } })).status ===
        'EXPIRED',
      15_000,
    );
    await expectLoadsIntact(fixture.prisma);
    expect(worker.stdout).toContain('Kafka topic bootstrap failed; retrying');
    expect(worker.stdout).not.toContain(ACTIVE);
    await stopWorker(worker);
    await fixture.prisma.offer.deleteMany();
    await fixture.prisma.orderEvent.deleteMany();
    await fixture.prisma.outboxEvent.deleteMany();
    await fixture.prisma.order.deleteMany();
  }, 40_000);

  describe('while Kafka is up', () => {
    let worker: ProcessHandle;

    beforeAll(async () => {
      await fixture.prisma.$executeRawUnsafe('CREATE TABLE lease_owners (owner text PRIMARY KEY)');
      await fixture.prisma.$executeRawUnsafe(`
        CREATE FUNCTION note_owner() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.locked_by IS NOT NULL THEN
            INSERT INTO lease_owners VALUES (NEW.locked_by) ON CONFLICT DO NOTHING;
          END IF;
          RETURN NEW;
        END $$`);
      await fixture.prisma.$executeRawUnsafe(
        'CREATE TRIGGER note_owner BEFORE UPDATE ON outbox_events FOR EACH ROW EXECUTE FUNCTION note_owner()',
      );
      worker = startWorker();
      await waitForOutput(worker, ACTIVE, 90_000);
    }, 100_000);

    it('publishes promptly after a request, without waiting for the fallback poll', async () => {
      await sleep(1500);
      const order = await createOrderUntil(app, fixture.env, actors, 'ACCEPTED');
      await waitFor(
        'every event of the order to be published',
        async () => {
          const rows = await fixture.prisma.outboxEvent.findMany({
            // The acceptance deadline is an event for later.
            where: { aggregateId: order.id, availableAt: { lte: new Date() } },
          });
          return rows.length >= 3 && rows.every((row) => row.publishedAt !== null);
        },
        5000,
      );
    }, 20_000);

    it('publishes a delayed event on time although nothing wakes it then', async () => {
      const dueAt = Date.now() + 4000;
      const id = await insertEvent(new Date(dueAt));
      await wake();
      const published = await waitFor('the delayed event', async () => await publishedAt(id));
      expect(published.getTime()).toBeGreaterThanOrEqual(dueAt);
      expect(published.getTime()).toBeLessThan(dueAt + 2000);
    }, 20_000);

    it('uses almost no transactions while idle, even with an accepted offer to watch', async () => {
      const riderId = actors.riders[1]!.id;
      await insertOfferedOrders(fixture.prisma, actors, [riderId], { status: 'ACCEPTED' });
      await pingRiders(fixture.redis, [riderId], actors.near);
      // The wake-up makes the relay look once. Idle sessions report statistics after 10 seconds.
      await wake();
      await sleep(11_000);
      const before = await readTransactions();
      await sleep(12_000);
      await pingRiders(fixture.redis, [riderId], actors.near);
      // The old loops ran about 32 transactions in this time.
      expect((await readTransactions()) - before).toBeLessThanOrEqual(8);
    }, 40_000);

    it('takes its leases under an ID that no other instance can have', async () => {
      await stopWorker(worker);
      const second = startWorker();
      await waitForOutput(second, ACTIVE, 90_000);
      const id = await insertEvent(new Date());
      await wake();
      await waitFor('the event to be published', async () => await publishedAt(id));
      const rows = await fixture.prisma.$queryRaw<Array<{ owner: string }>>`
        SELECT owner FROM lease_owners
      `;
      expect(rows.map((row) => row.owner)).toEqual([expect.any(String), expect.any(String)]);
      const uuids = rows.map(
        ({ owner }) =>
          /^worker-.+-\d+-([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/.exec(owner)?.[1],
      );
      expect(uuids).not.toContain(undefined);
      expect(new Set(uuids).size).toBe(2);
      await stopWorker(second);
    }, 120_000);
  });
});
