import { execFile } from 'node:child_process';
import { existsSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { Kafka, logLevel } from 'kafkajs';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { disconnectKafkaProducer } from '../src/infrastructure/kafka/producer.js';
import { ensureDomainTopics } from '../src/infrastructure/kafka/topics.js';
import {
  claimDueOutbox,
  claimOutboxBatch,
  markOutboxBatchPublished,
  markOutboxDeadLettered,
  markOutboxRetry,
  releaseOutboxBatch,
} from '../src/infrastructure/outbox/claim.js';
import { redriveOutbox } from '../src/infrastructure/outbox/redrive.js';
import { relayOutboxBatch } from '../src/infrastructure/outbox/relay.js';
import { startOutboxRelay } from '../src/workers/outbox-relay.worker.js';
import {
  domainEvent,
  openDispatchFixture,
  sleep,
  startCuttableProxy,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { createOrderUntil, postPing, seedActors, waitFor } from './helpers/integration.js';
import {
  assertDockerAvailable,
  startEmptyKafka,
  type KafkaContainer,
} from './helpers/kafka-container.js';
import {
  getFreePort,
  isAlive,
  isolatedProcessEnv,
  repoRoot,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';

const OLD = new Date('2020-01-01T00:00:00.000Z');

/** G2-03, G2-05 and G2-11: outbox rows through outages, redrives and shared leases. */
describe('outbox outages and redrive', () => {
  let fixture: DispatchFixture;
  let kafka: Kafka;

  beforeAll(async () => {
    fixture = await openDispatchFixture(4);
    kafka = new Kafka({ brokers: fixture.env.KAFKA_BROKERS, logLevel: logLevel.NOTHING });
    await ensureDomainTopics({
      kafka,
      partitions: 3,
      retentionMs: 86_400_000,
      retentionBytes: 1_073_741_824,
    });
  }, 60_000);

  afterAll(async () => {
    await disconnectKafkaProducer();
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await fixture.prisma.outboxEvent.deleteMany();
  });

  async function insertRow(
    data: {
      eventType?: string;
      payload?: object;
      availableAt?: Date;
      deadLetteredAt?: Date;
      publishedAt?: Date;
      attemptCount?: number;
    } = {},
  ): Promise<string> {
    const id = randomUUID();
    const aggregateId = randomUUID();
    const eventType = data.eventType ?? 'order.accepted';
    await fixture.prisma.outboxEvent.create({
      data: {
        id,
        aggregateId,
        eventType,
        payload: JSON.parse(domainEvent(aggregateId, eventType, { eventId: id })) as object,
        ...data,
      },
    });
    return id;
  }

  const readRow = (id: string) => fixture.prisma.outboxEvent.findUniqueOrThrow({ where: { id } });

  function relayOnce(maxAttempts = 10) {
    return relayOutboxBatch({
      prisma: fixture.prisma,
      kafka,
      workerId: `test-${randomUUID()}`,
      batchSize: 25,
      leaseSeconds: 30,
      maxAttempts,
    });
  }

  describe('Kafka outage', () => {
    it('keeps the relay loop trying past the attempt limit and publishes after recovery', async () => {
      await disconnectKafkaProducer();
      let reachable = true;
      let refused = 0;
      const flaky = new Kafka({
        brokers: async () => {
          refused += reachable ? 0 : 1;
          return reachable ? fixture.env.KAFKA_BROKERS : ['127.0.0.1:1'];
        },
        logLevel: logLevel.NOTHING,
        connectionTimeout: 500,
        retry: { retries: 0 },
      });
      const relay = startOutboxRelay({
        prisma: fixture.prisma,
        kafka: flaky,
        env: { ...fixture.env, OUTBOX_MAX_ATTEMPTS: 1, WORKER_IDLE_POLL_SECONDS: 1 },
        workerId: 'outage-test',
      });
      try {
        // The relay has already seen a healthy broker when the outage begins.
        await sleep(1500);
        reachable = false;
        const id = await insertRow({ eventType: 'dispatch.requested' });
        await waitFor('a failed publish', async () => (await readRow(id)).lastError !== null);
        refused = 0;
        await waitFor('two more failed runs', async () => refused >= 2);
        expect(await readRow(id)).toMatchObject({
          attemptCount: 0,
          deadLetteredAt: null,
          publishedAt: null,
        });
        reachable = true;
        await waitFor(
          'the event to be published',
          async () => (await readRow(id)).publishedAt !== null,
        );
      } finally {
        await relay.stop();
        await disconnectKafkaProducer();
      }
    }, 40_000);

    it('publishes after a broker that froze during the first connection answers again', async () => {
      await disconnectKafkaProducer();
      const proxy = await startCuttableProxy(`kafka://${fixture.env.KAFKA_BROKERS[0]!}`);
      const relay = startOutboxRelay({
        prisma: fixture.prisma,
        kafka: new Kafka({
          brokers: [new URL(proxy.url).host],
          logLevel: logLevel.NOTHING,
          connectionTimeout: 1000,
          requestTimeout: 1000,
          retry: { retries: 1 },
        }),
        env: { ...fixture.env, WORKER_IDLE_POLL_SECONDS: 1 },
        workerId: 'freeze-test',
      });
      try {
        // The topic check has passed, and the producer connects only for the first event.
        await sleep(2000);
        proxy.freeze();
        const id = await insertRow();
        await waitFor('a failed publish', async () => (await readRow(id)).lastError !== null);
        proxy.restore();
        await waitFor(
          'the event to be published after recovery',
          async () => (await readRow(id)).publishedAt !== null,
          40_000,
        );
      } finally {
        await relay.stop();
        await disconnectKafkaProducer();
        await proxy.close();
      }
    }, 90_000);

    it('isolates a record Kafka refuses, so only that one is dead-lettered', async () => {
      const first = await insertRow({ availableAt: OLD });
      const huge = await insertRow({ availableAt: new Date(OLD.getTime() + 1000) });
      const row = await readRow(huge);
      await fixture.prisma.outboxEvent.update({
        where: { id: huge },
        data: {
          payload: {
            ...(row.payload as object),
            payload: { order_id: row.aggregateId, blob: 'x'.repeat(2_000_000) },
          },
        },
      });
      const last = await insertRow();

      expect(await relayOnce(2)).toMatchObject({ published: 2, retried: 1, released: 0 });
      expect((await readRow(first)).publishedAt).not.toBeNull();
      expect((await readRow(last)).publishedAt).not.toBeNull();
      await fixture.prisma.outboxEvent.update({ where: { id: huge }, data: { availableAt: OLD } });
      expect(await relayOnce(2)).toMatchObject({ published: 0, deadLettered: 1 });
      expect(await readRow(huge)).toMatchObject({ publishedAt: null, attemptCount: 2 });
    }, 30_000);
  });

  describe('due times', () => {
    const claim = (batchSize = 25) =>
      claimDueOutbox(fixture.prisma, { workerId: 'due-test', batchSize, leaseSeconds: 20 });

    it('reports no due time for an empty outbox or one with only finished rows', async () => {
      expect(await claim()).toEqual({ events: [], nextDueInMs: null });
      await insertRow({ publishedAt: new Date() });
      await insertRow({ deadLetteredAt: new Date() });
      expect(await claim()).toEqual({ events: [], nextDueInMs: null });
    });

    it('reports when the next delayed or leased row can be claimed', async () => {
      const due = await insertRow({ availableAt: OLD });
      await insertRow({ availableAt: new Date(Date.now() + 60_000) });
      const later = await claim();
      expect(later.events.map((event) => event.id)).toEqual([due]);
      expect(later.nextDueInMs).toBeGreaterThan(55_000);
      expect(later.nextDueInMs).toBeLessThanOrEqual(60_500);

      const leased = await claim();
      expect(leased.events).toEqual([]);
      expect(leased.nextDueInMs).toBeGreaterThan(15_000);
      expect(leased.nextDueInMs).toBeLessThanOrEqual(20_000);
    });

    it('claims oldest first and reports zero while more rows are due', async () => {
      const ids: string[] = [];
      for (let index = 0; index < 3; index += 1) {
        ids.push(await insertRow({ availableAt: new Date(OLD.getTime() + index * 1000) }));
      }
      const first = await claim(2);
      expect(first.events.map((event) => event.id)).toEqual(ids.slice(0, 2));
      expect(first.nextDueInMs).toBe(0);
    });
  });

  it('fences a lease between two instances that share a host name and PID', async () => {
    const stale = `worker-host-1-${randomUUID()}`;
    const current = `worker-host-1-${randomUUID()}`;
    const id = await insertRow({ availableAt: OLD });
    const claimAs = (workerId: string) =>
      claimOutboxBatch(fixture.prisma, { workerId, batchSize: 1, leaseSeconds: 30 });
    expect(await claimAs(stale)).toHaveLength(1);
    await fixture.prisma.outboxEvent.update({ where: { id }, data: { leaseExpiresAt: OLD } });
    expect(await claimAs(current)).toHaveLength(1);

    const late = { workerId: stale, lastError: 'late', eventId: id, eventIds: [id] };
    expect(await markOutboxBatchPublished(fixture.prisma, late)).toBe(0);
    expect(await releaseOutboxBatch(fixture.prisma, late)).toBe(0);
    expect(await markOutboxRetry(fixture.prisma, { ...late, delayMs: 0 })).toBe(false);
    expect(await markOutboxDeadLettered(fixture.prisma, late)).toBe(false);
    expect(await readRow(id)).toMatchObject({ lockedBy: current, publishedAt: null });
    expect(
      await markOutboxBatchPublished(fixture.prisma, { workerId: current, eventIds: [id] }),
    ).toBe(1);
  });

  describe('redrive', () => {
    const dead = { deadLetteredAt: new Date(), attemptCount: 10 };
    const redrive = (options: Partial<Parameters<typeof redriveOutbox>[1]> = {}) =>
      redriveOutbox(fixture.prisma, { limit: 100, dryRun: false, ...options });

    it('changes nothing in a dry run, then queues the event once and the relay publishes it', async () => {
      const id = await insertRow(dead);
      const before = await readRow(id);
      expect(await redrive({ dryRun: true })).toEqual({ redriven: [id], invalid: [] });
      expect(await readRow(id)).toEqual(before);

      expect(await redrive()).toEqual({ redriven: [id], invalid: [] });
      expect(await readRow(id)).toMatchObject({ deadLetteredAt: null, attemptCount: 0 });
      expect(await redrive()).toEqual({ redriven: [], invalid: [] });
      expect(await relayOnce()).toMatchObject({ claimed: 1, published: 1 });
    });

    it('lists malformed events and leaves them dead-lettered', async () => {
      const good = await insertRow(dead);
      const broken = await insertRow({ ...dead, payload: { note: 'not an envelope' } });
      const foreign = await insertRow({
        ...dead,
        payload: JSON.parse(domainEvent(randomUUID())) as object,
      });
      const result = await redrive();
      expect(result.redriven).toEqual([good]);
      expect(result.invalid.sort()).toEqual([broken, foreign].sort());
      expect((await readRow(broken)).deadLetteredAt).not.toBeNull();
      expect((await readRow(foreign)).deadLetteredAt).not.toBeNull();
    });

    it('resends a published event only when it is named', async () => {
      const id = await insertRow({ publishedAt: new Date() });
      expect((await redrive()).redriven).toEqual([]);
      expect((await redrive({ eventId: id })).redriven).toEqual([id]);
      expect(await relayOnce()).toMatchObject({ published: 1 });
      const pending = await insertRow({ availableAt: new Date(Date.now() + 60_000) });
      expect((await redrive({ eventId: pending })).redriven).toEqual([]);
    });

    it('honours type and limit, and two redrives at once never take the same row', async () => {
      for (let index = 0; index < 6; index += 1) {
        await insertRow({ ...dead, eventType: index % 2 ? 'order.ready' : 'order.accepted' });
      }
      expect((await redrive({ eventType: 'order.ready', limit: 2 })).redriven).toHaveLength(2);
      const both = await Promise.all([redrive(), redrive()]);
      const ids = both.flatMap((result) => result.redriven);
      expect(new Set(ids).size).toBe(4);
      expect(ids).toHaveLength(4);
    });
  });

  describe('redrive command', () => {
    const entry = path.join(repoRoot, 'dist/cli/redrive-outbox.js');

    async function cli(args: string[], env: NodeJS.ProcessEnv = {}) {
      if (!existsSync(entry)) {
        throw new Error('dist/cli/redrive-outbox.js is missing; run npm run build first');
      }
      return await new Promise<{ code: unknown; stdout: string; stderr: string }>((resolve) => {
        execFile(
          process.execPath,
          [entry, ...args],
          {
            cwd: repoRoot,
            env: isolatedProcessEnv({
              DATABASE_URL: fixture.databaseUrl,
              DIRECT_URL: fixture.databaseUrl,
              ...env,
            }),
          },
          (error, stdout, stderr) => {
            resolve({ code: error ? error.code : 0, stdout, stderr });
          },
        );
      });
    }

    it('previews, redrives and resends one published event', async () => {
      const id = await insertRow({ deadLetteredAt: new Date(), attemptCount: 10 });
      const preview = await cli(['--dry-run']);
      expect(preview).toMatchObject({ code: 0, stderr: '' });
      expect(JSON.parse(preview.stdout)).toEqual({ dry_run: true, redriven: [id], invalid: [] });
      expect((await readRow(id)).deadLetteredAt).not.toBeNull();

      expect(JSON.parse((await cli([])).stdout)).toEqual({
        dry_run: false,
        redriven: [id],
        invalid: [],
      });
      expect((await readRow(id)).deadLetteredAt).toBeNull();
      await relayOnce();
      expect((await readRow(id)).publishedAt).not.toBeNull();
      expect(JSON.parse((await cli(['--event-id', id])).stdout)).toMatchObject({ redriven: [id] });
      expect((await readRow(id)).publishedAt).toBeNull();
    }, 30_000);

    it.each([['--event-id', 'nope'], ['--limit', '0'], ['--limit', '1001'], ['--all']])(
      'refuses %s %s with the usage text',
      async (...args) => {
        const id = await insertRow({ deadLetteredAt: new Date() });
        const result = await cli(args.filter(Boolean));
        expect(result.code).toBe(1);
        expect(result.stderr).toContain('Usage: redrive-outbox');
        expect((await readRow(id)).deadLetteredAt).not.toBeNull();
      },
    );

    it('fails without printing connection details when the database is unreachable', async () => {
      const url = 'postgres://user:hunter2@127.0.0.1:1/tomato';
      const result = await cli([], { DATABASE_URL: url, DIRECT_URL: url });
      expect(result.code).toBe(1);
      expect(result.stderr).toContain('Redrive failed');
      expect(result.stdout + result.stderr).not.toContain('hunter2');
    });
  });

  describe('worker and a broker of its own', () => {
    let container: KafkaContainer | undefined;
    let worker: ProcessHandle | undefined;

    afterAll(async () => {
      if (worker && isAlive(worker.child)) {
        worker.child.kill('SIGKILL');
        await waitForExit(worker.child, 5000);
      }
      await container?.remove();
    }, 30_000);

    it('offers a READY order after an outage longer than its publish attempts', async () => {
      await assertDockerAvailable();
      const { prisma, redis, env, databaseUrl, redisUrl } = fixture;
      const port = await getFreePort();
      container = await startEmptyKafka(port);
      worker = startDistProcess(
        'worker.js',
        isolatedProcessEnv({
          DATABASE_URL: databaseUrl,
          DIRECT_URL: databaseUrl,
          REDIS_URL: redisUrl,
          KAFKA_BROKERS: `127.0.0.1:${port}`,
          OUTBOX_MAX_ATTEMPTS: '1',
        }),
      );
      await waitForOutput(worker, 'Outbox relay, dispatch, and tracking are active', 45_000);
      const app = createApp({ env, prisma, redis });
      const actors = await seedActors(app);
      const earlier = await createOrderUntil(app, env, actors, 'PAID');
      await waitFor(
        'publishing to work before the outage',
        async () =>
          (await prisma.outboxEvent.count({
            where: { aggregateId: earlier.id, publishedAt: { not: null } },
          })) === 2,
      );

      await container.pause();
      const order = await createOrderUntil(app, env, actors, 'READY');
      await waitForOutput(worker, '"failures":2', 45_000);
      const during = await prisma.outboxEvent.findMany();
      expect(during.length).toBeGreaterThan(0);
      expect(during.filter((row) => row.deadLetteredAt !== null)).toEqual([]);
      await container.resume();

      await waitForOutput(worker, 'Outbox relay recovered', 45_000);
      let sequence = 0;
      const offer = await waitFor(
        'the order to be offered',
        async () => {
          sequence += 1;
          await postPing(app, actors.riders[0]!, actors.near, sequence);
          return (await prisma.offer.findFirst({ where: { orderId: order.id } })) ?? undefined;
        },
        90_000,
      );
      expect(offer.riderId).toBe(actors.riders[0]!.id);
      expect(await prisma.outboxEvent.count({ where: { deadLetteredAt: { not: null } } })).toBe(0);
    }, 240_000);
  });
});
