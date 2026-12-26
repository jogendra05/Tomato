import { randomUUID } from 'node:crypto';
import { Partitioners } from 'kafkajs';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { rejectRiderOffer } from '../src/modules/dispatch/offer.service.js';
import { WORKER_WAKE_CHANNEL } from '../src/infrastructure/redis/location-keys.js';
import { reportApiAlive } from '../src/infrastructure/redis/rider-presence.js';
import { insertOutboxEvent } from '../src/modules/orders/outbox.js';
import { openBatchWorld, type BatchWorld, type Pair } from './helpers/batches.js';
import { pretendLastSeen, pretendObservedFor, sleep } from './helpers/dispatch.js';
import { requireTestEnv, uniqueNear, waitFor } from './helpers/integration.js';
import {
  getFreePort,
  isAlive,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';

const ACTIVE = 'Outbox relay, dispatch, and tracking are active';
/** Kafka hands the partitions of a killed consumer to the next one after its session timeout. */
const TAKEOVER_MS = 60_000;

/**
 * Real worker and API processes, killed at an exact point of a transaction. A trigger makes the
 * chosen statement, or the commit, wait for an advisory lock that the test holds.
 */
describe('processes killed while they work on a batch', () => {
  let world: BatchWorld;
  const processes: ProcessHandle[] = [];

  beforeAll(async () => {
    world = await openBatchWorld(6);
    const { prisma } = world;
    for (const statement of [
      'CREATE TABLE gates (order_id uuid, at text, key int)',
      `CREATE FUNCTION wait_at_gate() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
         PERFORM pg_advisory_xact_lock_shared(key) FROM gates
         WHERE order_id = NEW.order_id AND at = TG_ARGV[0];
         RETURN NEW;
       END $$`,
      `CREATE TRIGGER gate_event BEFORE INSERT ON order_events
       FOR EACH ROW EXECUTE FUNCTION wait_at_gate('event')`,
      `CREATE CONSTRAINT TRIGGER gate_commit AFTER INSERT ON order_events
       DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_at_gate('commit')`,
    ]) {
      await prisma.$executeRawUnsafe(statement);
    }
  }, 60_000);

  afterAll(async () => {
    await killAll();
    await world?.close();
  }, 30_000);

  beforeEach(() => async () => {
    await killAll();
    await world.expectConsistent();
  });

  async function kill(handle: ProcessHandle): Promise<void> {
    handle.child.kill('SIGKILL');
    await waitForExit(handle.child, 5000);
  }

  async function killAll(): Promise<void> {
    for (const handle of processes.splice(0)) {
      if (isAlive(handle.child)) {
        await kill(handle);
      }
    }
  }

  function start(entry: 'api.js' | 'worker.js', env: NodeJS.ProcessEnv = {}): ProcessHandle {
    const handle = startDistProcess(
      entry,
      isolatedProcessEnv({
        DATABASE_URL: world.fixture.databaseUrl,
        DIRECT_URL: world.fixture.databaseUrl,
        REDIS_URL: world.fixture.redisUrl,
        JWT_SECRET: world.env.JWT_SECRET,
        ...env,
      }),
    );
    processes.push(handle);
    return handle;
  }

  let nextKey = 1000;
  /** Stops whoever writes an event of this order, or commits one, until `open` is called. */
  async function closeGate(orderId: string, at: 'event' | 'commit') {
    const { prisma } = world;
    nextKey += 1;
    const key = nextKey;
    await prisma.$executeRaw`INSERT INTO gates VALUES (${orderId}::uuid, ${at}, ${key}::int)`;
    let release = (): void => undefined;
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    let closed = false;
    const holder = prisma.$transaction(
      async (tx) => {
        await tx.$executeRaw`SELECT pg_advisory_xact_lock(${key}::int)`;
        closed = true;
        await released;
      },
      { timeout: 90_000 },
    );
    await waitFor('the gate to close', async () => closed);
    return {
      /** Tables in which the session that waits at the gate has uncommitted changes. */
      waitForVisitor: async (): Promise<string[]> =>
        await waitFor('a transaction at the gate', async () => {
          const rows = await prisma.$queryRaw<Array<{ relation: string }>>`
            SELECT changed.relation::regclass::text AS relation
            FROM pg_locks waiting
            INNER JOIN pg_locks changed ON changed.pid = waiting.pid
              AND changed.locktype = 'relation' AND changed.mode = 'RowExclusiveLock'
            WHERE waiting.locktype = 'advisory' AND NOT waiting.granted
              AND waiting.objid = ${key}::int
              AND waiting.database = (SELECT oid FROM pg_database WHERE datname = current_database())`;
          return rows.length > 0 && rows.map((row) => row.relation);
        }),
      open: async (): Promise<void> => {
        release();
        await holder;
        await prisma.$executeRaw`DELETE FROM gates WHERE key = ${key}::int`;
        // The abandoned session notices that its client is gone, or has committed.
        await waitFor('the transaction to end', async () => {
          const [row] = await prisma.$queryRaw<Array<{ open: number }>>`
            SELECT COUNT(*)::int AS open FROM pg_stat_activity
            WHERE datname = current_database() AND pid <> pg_backend_pid()
              AND state <> 'idle' AND backend_xid IS NOT NULL`;
          return row!.open === 0;
        });
      },
    };
  }

  const partitionOf = (orderId: string): number =>
    Partitioners.DefaultPartitioner()({
      topic: 'any',
      partitionMetadata: Array.from({ length: world.env.KAFKA_NUM_PARTITIONS }, (_, index) => ({
        partitionErrorCode: 0,
        partitionId: index,
        leader: 0,
        replicas: [],
        isr: [],
      })),
      message: { key: orderId, value: '' },
    });

  const requestDispatch = (orderId: string): Promise<void> =>
    world.prisma.$transaction((tx) =>
      insertOutboxEvent(tx, {
        aggregateId: orderId,
        eventType: 'dispatch.requested',
        payload: { order_id: orderId },
      }),
    );
  const inboxRows = async (orderId: string): Promise<number> => {
    const { prisma } = world;
    const events = await prisma.outboxEvent.findMany({
      where: { aggregateId: orderId, eventType: 'dispatch.requested' },
    });
    return await prisma.consumerInbox.count({
      where: { consumerName: 'tomato-dispatch', eventId: { in: events.map(({ id }) => id) } },
    });
  };

  it('a worker killed before or just after the commit of a batch leaves exactly one', async () => {
    const { prisma } = world;
    const riders = await world.newRiders(2);
    const pairs: string[][] = [];
    for (const rider of riders) {
      const near = uniqueNear();
      await world.ping(rider.id, near);
      let orders = await world.insertOrders(world.fittingTrips(near));
      // Each worker handles two partitions at once, so both batches can be in progress together.
      while (pairs[0] && partitionOf(orders[0]!) === partitionOf(pairs[0][0]!)) {
        await prisma.order.deleteMany({ where: { id: { in: orders } } });
        orders = await world.insertOrders(world.fittingTrips(near));
      }
      pairs.push(orders);
    }
    const [lost, kept] = pairs as [string[], string[]];
    // The first event is written after both offers and both places on the rider.
    const beforeCommit = await closeGate(lost[0]!, 'event');
    const atCommit = await closeGate(kept[0]!, 'commit');
    const kafka = {
      KAFKA_BROKERS: requireTestEnv('TOMATO_TEST_KAFKA_BROKERS'),
      // Longer than the takeover, so that no offer expires meanwhile.
      OFFER_TTL_SECONDS: '600',
    };
    const first = start('worker.js', kafka);
    await waitForOutput(first, ACTIVE, 90_000);
    await requestDispatch(lost[0]!);
    await requestDispatch(kept[0]!);
    await world.redis.publish(WORKER_WAKE_CHANNEL, '1');
    expect(await beforeCommit.waitForVisitor()).toEqual(
      expect.arrayContaining(['offers', 'riders', 'consumer_inbox']),
    );
    await atCommit.waitForVisitor();

    // Frozen, the process cannot tell Kafka that it handled the event that now commits.
    first.child.kill('SIGSTOP');
    // The other transaction still waits, so only the commit can finish now.
    const opened = atCommit.open();
    const offersOf = (orders: string[]) =>
      prisma.offer.findMany({ where: { orderId: { in: orders } } });
    await waitFor('the commit', async () => (await offersOf(kept)).length === 2);
    await kill(first);
    await Promise.all([opened, beforeCommit.open()]);

    expect(await offersOf(lost)).toEqual([]);
    expect(await inboxRows(lost[0]!)).toBe(0);
    expect(await world.loadOf(riders[0]!.id)).toBe(0);
    for (const id of lost) {
      expect(await world.readOrder(id)).toMatchObject({
        status: 'READY',
        dispatchStatus: 'QUEUED',
        assignedRiderId: null,
      });
    }
    expect(await inboxRows(kept[0]!)).toBe(1);
    const survivors = await offersOf(kept);

    const next = start('worker.js', kafka);
    await waitForOutput(next, ACTIVE, 90_000);
    const batch = await waitFor(
      'the event to be delivered again',
      async () => {
        const offers = await offersOf(lost);
        return offers.length > 0 && offers;
      },
      TAKEOVER_MS,
    );
    // Later requests of both partners change nothing.
    await requestDispatch(lost[1]!);
    await requestDispatch(kept[1]!);
    await world.redis.publish(WORKER_WAKE_CHANNEL, '1');
    await sleep(2000);
    expect(await offersOf(lost)).toHaveLength(2);
    expect(new Set(batch.map((offer) => offer.batchId)).size).toBe(1);
    expect(batch.map((offer) => offer.riderId)).toEqual([riders[0]!.id, riders[0]!.id]);
    expect((await offersOf(kept)).map(({ id }) => id).sort()).toEqual(
      survivors.map(({ id }) => id).sort(),
    );
    expect(await world.loadOf(riders[0]!.id)).toBe(2);
    expect(await world.loadOf(riders[1]!.id)).toBe(2);
  }, 200_000);

  it.each(['timeout', 'offline rider'])(
    'a worker killed while it ends a batch after a %s releases nothing, and the next one all',
    async (reason) => {
      const { prisma, redis } = world;
      const pair = await world.offerPair(await world.newRiders(1));
      let heartbeat: NodeJS.Timeout | undefined;
      if (reason === 'timeout') {
        await world.setDeadline(pair, -1);
      } else {
        await answer(world.api.url, pair, 0);
        await answer(world.api.url, pair, 1);
        await pretendObservedFor(redis, 120);
        await pretendLastSeen(redis, [pair.rider.id], 61);
        heartbeat = setInterval(() => void reportApiAlive(redis), 1000);
      }
      const before = await world.statusesOf(pair.offers);
      try {
        // Offers end in the order of pickup, so the first one is already released at this point.
        const last = await prisma.offer.findFirstOrThrow({
          where: { orderId: { in: pair.orders }, batchPosition: 2 },
        });
        const gate = await closeGate(last.orderId, 'event');
        const worker = start('worker.js');
        expect(await gate.waitForVisitor()).toEqual(
          expect.arrayContaining(['offers', 'riders', 'orders', 'order_events', 'outbox_events']),
        );
        await kill(worker);
        await gate.open();
        expect(await world.statusesOf(pair.offers)).toEqual(before);
        expect(await world.loadOf(pair.rider.id)).toBe(2);
        await world.expectConsistent();

        start('worker.js');
        const ended = reason === 'timeout' ? 'EXPIRED' : 'CANCELLED';
        await waitFor('both offers to end', async () =>
          (await world.statusesOf(pair.offers)).every((status) => status === ended),
        );
      } finally {
        clearInterval(heartbeat);
      }
      expect(await world.loadOf(pair.rider.id)).toBe(0);
      for (const id of pair.orders) {
        expect(await world.readOrder(id)).toMatchObject({
          status: 'READY',
          dispatchStatus: 'QUEUED',
          assignedRiderId: null,
        });
        expect(
          await prisma.outboxEvent.count({
            where: { aggregateId: id, eventType: 'dispatch.requested' },
          }),
        ).toBe(1);
      }
    },
    60_000,
  );

  const answer = async (url: string, pair: Pair, index: 0 | 1): Promise<number> =>
    (
      await fetch(`${url}/api/riders/${pair.rider.id}/offers/${pair.offers[index]}/accept`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${pair.rider.token}` },
      })
    ).status;

  it.each(['event', 'commit'] as const)(
    'an API killed while a rider accepts a batch, at the %s, assigns both orders or none',
    async (at) => {
      const pair = await world.offerPair(await world.newRiders(1));
      const port = await getFreePort();
      const api = start('api.js', { PORT: String(port) });
      await waitForOutput(api, 'API process listening', 15_000);
      const last = await world.prisma.offer.findFirstOrThrow({
        where: { orderId: { in: pair.orders }, batchPosition: 2 },
      });
      const gate = await closeGate(last.orderId, at);
      const lostAnswer = answer(`http://127.0.0.1:${port}`, pair, 0).catch(() => 'no answer');
      expect(await gate.waitForVisitor()).toEqual(expect.arrayContaining(['offers', 'orders']));
      await kill(api);
      expect(await lostAnswer).toBe('no answer');
      await gate.open();

      // COMMIT had already reached PostgreSQL in the second case.
      const status = at === 'event' ? 'PENDING' : 'ACCEPTED';
      expect(await world.statusesOf(pair.offers)).toEqual([status, status]);
      for (const id of pair.orders) {
        expect((await world.readOrder(id)).assignedRiderId).toBe(
          at === 'event' ? null : pair.rider.id,
        );
      }
      await world.expectConsistent();
      // The rider heard nothing and tries again.
      expect(await answer(world.api.url, pair, 0)).toBe(200);
      expect(await answer(world.api.url, pair, 1)).toBe(200);
      expect(await world.statusesOf(pair.offers)).toEqual(['ACCEPTED', 'ACCEPTED']);
      expect(await world.loadOf(pair.rider.id)).toBe(2);
      expect(
        await world.prisma.orderEvent.count({
          where: { orderId: { in: pair.orders }, eventType: 'dispatch.offer_accepted' },
        }),
      ).toBe(2);
    },
    60_000,
  );

  it('handles the same event only once, also when it comes again after the offers ended', async () => {
    // The second rider could take the orders if the event were handled again.
    const [rider, other] = await world.newRiders(2);
    const near = uniqueNear();
    await world.ping(rider!.id, near);
    const orders = await world.insertOrders(world.fittingTrips(near));
    const eventId = randomUUID();
    await Promise.all([1, 2, 3].map(() => world.dispatch(orders[0]!, { eventId })));
    expect(await world.prisma.offer.count({ where: { orderId: { in: orders } } })).toBe(2);
    expect(await world.loadOf(rider!.id)).toBe(2);

    const offer = await world.prisma.offer.findFirstOrThrow({ where: { orderId: orders[0]! } });
    await rejectRiderOffer(world.prisma, rider!.id, offer.id);
    await world.ping(other!.id, near);
    await world.dispatch(orders[0]!, { eventId });
    expect(await world.prisma.offer.count({ where: { orderId: { in: orders } } })).toBe(2);
    await world.dispatch(orders[0]!);
    expect(await world.loadOf(other!.id)).toBeGreaterThan(0);
  });
});
