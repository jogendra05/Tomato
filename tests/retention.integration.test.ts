import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { promisify } from 'node:util';
import type { OrderStatus, PrismaClient } from '@prisma/client';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import {
  countExpiredRows,
  deleteExpiredRows,
  retentionPolicyFromEnv,
  type RetentionPolicy,
} from '../src/infrastructure/database/retention.js';
import {
  insertOfferedOrders,
  insertReadyOrders,
  openDispatchFixture,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { seedActors, type SeededActors } from './helpers/integration.js';
import { isolatedProcessEnv, repoRoot } from './helpers/process.js';

const HOUR_MS = 3_600_000;
const hoursAgo = (hours: number): Date => new Date(Date.now() - hours * HOUR_MS);

/** G3-11: old technical records go, business records stay. */
describe('retention', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let policy: RetentionPolicy;
  let actors: SeededActors;

  beforeAll(async () => {
    fixture = await openDispatchFixture(1);
    ({ prisma } = fixture);
    policy = retentionPolicyFromEnv(fixture.env);
    actors = await seedActors(createApp(fixture), { riders: 2 });
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    await prisma.outboxEvent.deleteMany();
    await prisma.consumerInbox.deleteMany();
    await prisma.delayAssessment.deleteMany();
  });

  async function orderWith(status: OrderStatus): Promise<string> {
    const [id] = await insertReadyOrders(prisma, actors, 1);
    await prisma.order.update({ where: { id }, data: { status } });
    return id!;
  }

  async function sentEvents(orderId: string, count: number, hours: number): Promise<string[]> {
    const ids = Array.from({ length: count }, () => randomUUID());
    await prisma.outboxEvent.createMany({
      data: ids.map((id) => ({
        id,
        aggregateId: orderId,
        eventType: 'order.ready',
        payload: {},
        createdAt: hoursAgo(hours),
        publishedAt: hoursAgo(hours),
      })),
    });
    return ids;
  }

  const clean = (maxBatchesPerTable = 100) =>
    deleteExpiredRows(prisma, policy, { maxBatchesPerTable });
  const remaining = async (): Promise<string[]> =>
    (await prisma.outboxEvent.findMany({ select: { id: true } })).map((event) => event.id).sort();

  it('keeps consumer records longer than Kafka and the outbox can repeat an event', () => {
    expect(policy).toEqual({ outboxHours: 72, inboxHours: 96, assessmentDays: 90 });
  });

  it('deletes only old sent events of finished orders', async () => {
    const finished = [await orderWith('DELIVERED'), await orderWith('CANCELLED')];
    const keep: string[] = [];
    for (const status of ['PLACED', 'ACCEPTED', 'READY', 'PICKED_UP'] as const) {
      keep.push(...(await sentEvents(await orderWith(status), 1, 1000)));
    }
    for (const orderId of finished) {
      await sentEvents(orderId, 3, 73);
      keep.push(...(await sentEvents(orderId, 1, 71)));
      const [unsent, dead] = await sentEvents(orderId, 2, 1000);
      await prisma.outboxEvent.update({ where: { id: unsent }, data: { publishedAt: null } });
      await prisma.outboxEvent.update({
        where: { id: dead },
        data: { publishedAt: null, deadLetteredAt: hoursAgo(1000) },
      });
      keep.push(unsent!, dead!);
    }

    const before = await prisma.outboxEvent.count();
    expect(await countExpiredRows(prisma, policy)).toMatchObject({ outbox_events: 6 });
    expect(await prisma.outboxEvent.count()).toBe(before);
    expect(await clean()).toMatchObject({ outbox_events: 6 });
    expect(await remaining()).toEqual(keep.sort());
    expect(await clean()).toMatchObject({ outbox_events: 0 });
    expect(await remaining()).toEqual(keep.sort());
  });

  it('keeps a consumer record while its event can still come back', async () => {
    const [stillThere] = await sentEvents(await orderWith('READY'), 1, 1000);
    const [recent, old] = [randomUUID(), randomUUID()];
    await prisma.consumerInbox.createMany({
      data: [
        { consumerName: 'tomato-dispatch', eventId: stillThere!, processedAt: hoursAgo(1000) },
        { consumerName: 'tomato-dispatch', eventId: recent, processedAt: hoursAgo(95) },
        { consumerName: 'tomato-dispatch', eventId: old, processedAt: hoursAgo(97) },
      ],
    });
    expect(await clean()).toMatchObject({ consumer_inbox: 1 });
    const left = await prisma.consumerInbox.findMany({ select: { eventId: true } });
    expect(left.map((row) => row.eventId).sort()).toEqual([stillThere!, recent].sort());
  });

  it('announces with a dry run exactly what the cleanup then deletes', async () => {
    const finished = await orderWith('DELIVERED');
    const expired = await sentEvents(finished, 3, 1000);
    const active = await sentEvents(await orderWith('PICKED_UP'), 2, 1000);
    const [dead, unsent] = await sentEvents(finished, 2, 1000);
    await prisma.outboxEvent.update({
      where: { id: dead },
      data: { publishedAt: null, deadLetteredAt: hoursAgo(1000) },
    });
    await prisma.outboxEvent.update({ where: { id: unsent }, data: { publishedAt: null } });
    const kept = [...active, dead!, unsent!];
    await prisma.consumerInbox.createMany({
      data: [...expired, ...kept, randomUUID()].map((eventId) => ({
        consumerName: 'tomato-dispatch',
        eventId,
        processedAt: hoursAgo(1000),
      })),
    });
    // Its event may go, but Kafka could still deliver it again.
    const [recentlyHandled] = await sentEvents(finished, 1, 80);
    await prisma.consumerInbox.create({
      data: {
        consumerName: 'tomato-dispatch',
        eventId: recentlyHandled!,
        processedAt: hoursAgo(80),
      },
    });

    const announced = await countExpiredRows(prisma, policy);
    expect(announced).toEqual({ outbox_events: 4, consumer_inbox: 4, delay_assessments: 0 });
    expect(await clean()).toEqual(announced);
    const left = await prisma.consumerInbox.findMany({ select: { eventId: true } });
    expect(left.map((row) => row.eventId).sort()).toEqual([...kept, recentlyHandled!].sort());
    expect(await remaining()).toEqual([...kept].sort());
    expect(await countExpiredRows(prisma, policy)).toEqual({
      outbox_events: 0,
      consumer_inbox: 0,
      delay_assessments: 0,
    });
  });

  it('never touches orders, payments, history or offers', async () => {
    const [row] = await insertOfferedOrders(prisma, actors, [actors.riders[0]!.id], {
      status: 'ACCEPTED',
    });
    const orderId = row!.orderId;
    await prisma.order.update({
      where: { id: orderId },
      data: { status: 'DELIVERED', createdAt: hoursAgo(20_000), deliveredAt: hoursAgo(20_000) },
    });
    await prisma.payment.create({
      data: { orderId, status: 'SUCCEEDED', amountPaise: 100, createdAt: hoursAgo(20_000) },
    });
    await prisma.orderEvent.create({
      data: {
        orderId,
        sequence: 1,
        eventType: 'order.delivered',
        payload: {},
        createdAt: hoursAgo(20_000),
      },
    });
    await prisma.delayAssessment.createMany({
      data: [91, 89].map((days) => ({
        orderId,
        reasonCode: 'NOT_DELAYED' as const,
        evidence: [],
        confidence: 1,
        assessedAt: hoursAgo(days * 24),
      })),
    });
    await sentEvents(orderId, 2, 1000);
    const counts = () =>
      Promise.all([
        prisma.order.count(),
        prisma.payment.count(),
        prisma.orderEvent.count(),
        prisma.offer.count(),
      ]);
    const before = await counts();
    expect(await clean()).toEqual({ outbox_events: 2, consumer_inbox: 0, delay_assessments: 1 });
    expect(await counts()).toEqual(before);
  });

  it('works in batches, continues where it stopped, and may run twice at once', async () => {
    const orderId = await orderWith('DELIVERED');
    await sentEvents(orderId, 1700, 100);
    expect(await clean(1)).toMatchObject({ outbox_events: 500 });
    expect(await prisma.outboxEvent.count()).toBe(1200);
    const runs = await Promise.all([clean(), clean(), clean()]);
    expect(runs.reduce((sum, run) => sum + run.outbox_events, 0)).toBe(1200);
    // A run that found rows locked by another one leaves them, so one more run may be needed.
    await clean();
    expect(await prisma.outboxEvent.count()).toBe(0);
  });

  it('counts with --dry-run and deletes without it, from the command line', async () => {
    await sentEvents(await orderWith('DELIVERED'), 4, 100);
    const run = async (...args: string[]): Promise<{ dry_run: boolean; rows: unknown }> => {
      const { stdout } = await promisify(execFile)(
        process.execPath,
        [path.join(repoRoot, 'dist/cli/cleanup-database.js'), ...args],
        { env: isolatedProcessEnv({ DATABASE_URL: fixture.databaseUrl }) },
      );
      return JSON.parse(stdout) as { dry_run: boolean; rows: unknown };
    };
    const rows = { outbox_events: 4, consumer_inbox: 0, delay_assessments: 0 };
    expect(await run('--dry-run')).toMatchObject({ dry_run: true, rows });
    expect(await prisma.outboxEvent.count()).toBe(4);
    expect(await run()).toMatchObject({ dry_run: false, rows });
    expect(await prisma.outboxEvent.count()).toBe(0);
  }, 20_000);
});
