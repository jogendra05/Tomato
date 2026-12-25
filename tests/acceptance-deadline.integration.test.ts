import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import {
  expireAcceptance,
  repairAcceptanceDeadlines,
} from '../src/modules/orders/acceptance-deadline.js';
import { listOrdersNeedingAttention, redriveOrder } from '../src/modules/orders/redrive.service.js';
import { startMaintenance } from '../src/workers/maintenance.worker.js';
import { captureLogs, openDispatchFixture, type DispatchFixture } from './helpers/dispatch.js';
import {
  createOrderUntil,
  postPayment,
  postStatus,
  seedActors,
  waitFor,
  type Actor,
  type SeededActors,
} from './helpers/integration.js';

/** The restaurant's time to accept a paid order, and what happens when it passes. */
describe('restaurant acceptance deadline', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: ReturnType<typeof createApp>;
  let actors: SeededActors;
  let restaurant: Actor;
  let customer: Actor;

  beforeAll(async () => {
    fixture = await openDispatchFixture(9);
    ({ prisma, redis, env } = fixture);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    actors = await seedActors(app);
    restaurant = actors.restaurants[0]!;
    customer = actors.customers[0]!;
  });

  const paidOrder = async (): Promise<string> =>
    (await createOrderUntil(app, env, actors, 'PAID')).id;
  const readOrder = (id: string) => prisma.order.findUniqueOrThrow({ where: { id } });
  const eventTypes = async (id: string): Promise<string[]> =>
    (
      await prisma.orderEvent.findMany({ where: { orderId: id }, orderBy: { sequence: 'asc' } })
    ).map((event) => event.eventType);
  const passDeadline = (id: string) =>
    prisma.order.update({
      where: { id },
      data: { acceptDeadlineAt: new Date(Date.now() - 1000) },
    });
  const redrive = (id: string) =>
    redriveOrder(prisma, {
      orderId: id,
      acceptTimeoutSeconds: 300,
      strandedAfterSeconds: 240,
      dryRun: false,
    });

  it('gives the restaurant five minutes from the payment and stores a check for then', async () => {
    const before = Date.now();
    const id = await paidOrder();
    const { acceptDeadlineAt } = await readOrder(id);
    expect(acceptDeadlineAt!.getTime() - before).toBeGreaterThanOrEqual(300_000);
    expect(acceptDeadlineAt!.getTime() - Date.now()).toBeLessThanOrEqual(300_000);
    const checks = await prisma.outboxEvent.findMany({
      where: { aggregateId: id, eventType: 'order.acceptance_deadline' },
    });
    expect(checks).toHaveLength(1);
    expect(checks[0]).toMatchObject({ availableAt: acceptDeadlineAt, publishedAt: null });
  });

  it('accepts in time, and the check that follows changes nothing', async () => {
    const id = await paidOrder();
    expect((await postStatus(app, restaurant, id, 'ACCEPTED')).status).toBe(200);
    await passDeadline(id);
    expect(await expireAcceptance(prisma, id)).toBe(false);
    expect(await readOrder(id)).toMatchObject({
      status: 'ACCEPTED',
      refundRequired: false,
      opsAttentionReason: null,
    });
    expect((await postStatus(app, restaurant, id, 'READY')).status).toBe(200);
  });

  it('refuses a late acceptance and hands the order to operations once', async () => {
    const id = await paidOrder();
    expect(await expireAcceptance(prisma, id)).toBe(false);
    await passDeadline(id);
    // Also before the check ran.
    const late = await postStatus(app, restaurant, id, 'ACCEPTED');
    expect(late.status).toBe(409);
    expect(late.body.error.code).toBe('ACCEPTANCE_DEADLINE_PASSED');

    const logs = captureLogs();
    const results = await Promise.all(
      Array.from({ length: 5 }, () => expireAcceptance(prisma, id)),
    ).finally(logs.restore);
    expect(results.filter(Boolean)).toHaveLength(1);
    expect(await expireAcceptance(prisma, id)).toBe(false);
    expect(logs.records.filter((record) => record.alert === true)).toMatchObject([
      { order_id: id, reason: 'RESTAURANT_TIMEOUT' },
    ]);

    expect(await readOrder(id)).toMatchObject({
      status: 'PLACED',
      paymentStatus: 'SUCCEEDED',
      refundRequired: true,
      dispatchStatus: 'NOT_QUEUED',
      opsAttentionReason: 'RESTAURANT_TIMEOUT',
    });
    expect(await eventTypes(id)).toEqual([
      'order.created',
      'payment.succeeded',
      'order.acceptance_expired',
    ]);
    expect(await prisma.payment.count({ where: { orderId: id, status: 'SUCCEEDED' } })).toBe(1);
    expect(
      await prisma.outboxEvent.count({
        where: { aggregateId: id, eventType: 'dispatch.requested' },
      }),
    ).toBe(0);
    expect((await postStatus(app, restaurant, id, 'ACCEPTED')).status).toBe(409);

    const asked = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${customer.token}`)
      .send({ order_id: id, question: 'Why is it late?' });
    expect(asked.body.delay.reason_code).toBe('RESTAURANT_PREPARATION');
    expect(asked.body.answer).toContain('needs help from our team');
  });

  it('gives the restaurant new time after a redrive, and an old check does not end it', async () => {
    const id = await paidOrder();
    await passDeadline(id);
    await expireAcceptance(prisma, id);
    const answers = await Promise.all([redrive(id), redrive(id), redrive(id)]);
    expect(answers.sort()).toEqual(['ACCEPTANCE_REOPENED', 'NOTHING_TO_DO', 'NOTHING_TO_DO']);
    expect(await expireAcceptance(prisma, id)).toBe(false);
    expect(await readOrder(id)).toMatchObject({
      status: 'PLACED',
      refundRequired: false,
      opsAttentionReason: null,
    });
    expect((await postStatus(app, restaurant, id, 'ACCEPTED')).status).toBe(200);
  });

  it('keeps the refund when the customer cancels an expired order', async () => {
    const id = await paidOrder();
    await passDeadline(id);
    await expireAcceptance(prisma, id);
    expect((await postStatus(app, customer, id, 'CANCELLED')).body).toMatchObject({
      status: 'CANCELLED',
      refund_required: true,
    });
    expect((await readOrder(id)).opsAttentionReason).toBeNull();
  });

  it('has exactly one outcome when acceptance and check meet', async () => {
    const ids = await Promise.all(Array.from({ length: 10 }, paidOrder));
    await prisma.order.updateMany({
      where: { id: { in: ids } },
      data: { acceptDeadlineAt: new Date(Date.now() + 150) },
    });
    await Promise.all(
      ids.map(async (id, index) => {
        await new Promise((resolve) => {
          setTimeout(resolve, 100 + index * 10);
        });
        const [accepted, expired] = await Promise.all([
          postStatus(app, restaurant, id, 'ACCEPTED'),
          expireAcceptance(prisma, id),
        ]);
        await expireAcceptance(prisma, id);
        const order = await readOrder(id);
        if (accepted.status === 200) {
          expect(expired).toBe(false);
          expect(order).toMatchObject({ status: 'ACCEPTED', opsAttentionReason: null });
        } else {
          expect(accepted.status).toBe(409);
          expect(order.status).toBe('PLACED');
        }
      }),
    );
  });

  describe('repair of lost deadlines', () => {
    it('hands over an overdue order whose event was lost, once', async () => {
      const [lost, inTime] = [await paidOrder(), await paidOrder()];
      await prisma.outboxEvent.deleteMany({ where: { aggregateId: { in: [lost, inTime] } } });
      await passDeadline(lost);
      const results = await Promise.all(
        Array.from({ length: 4 }, () => repairAcceptanceDeadlines(prisma, 300)),
      );
      expect(results.reduce((sum, result) => sum + result.expired, 0)).toBe(1);
      expect(await repairAcceptanceDeadlines(prisma, 300)).toEqual({ expired: 0, started: 0 });
      expect(await readOrder(lost)).toMatchObject({
        refundRequired: true,
        opsAttentionReason: 'RESTAURANT_TIMEOUT',
      });
      expect((await eventTypes(lost)).filter((t) => t === 'order.acceptance_expired')).toHaveLength(
        1,
      );
      expect((await readOrder(inTime)).opsAttentionReason).toBeNull();
      const listed = await listOrdersNeedingAttention(prisma, {
        limit: 100,
        strandedAfterSeconds: 240,
      });
      expect(listed.map((order) => order.order_id)).toContain(lost);
      expect(await redrive(lost)).toBe('ACCEPTANCE_REOPENED');
    });

    it('starts the full time for a paid order without a deadline, and for no other', async () => {
      const paid = await paidOrder();
      const unpaid = (await createOrderUntil(app, env, actors, 'PLACED')).id;
      const accepted = (await createOrderUntil(app, env, actors, 'ACCEPTED')).id;
      const ids = [paid, unpaid, accepted];
      await prisma.outboxEvent.deleteMany({ where: { aggregateId: { in: ids } } });
      await prisma.order.updateMany({
        where: { id: { in: ids } },
        data: { acceptDeadlineAt: null },
      });
      const results = await Promise.all(
        Array.from({ length: 4 }, () => repairAcceptanceDeadlines(prisma, 300)),
      );
      expect(results.reduce((sum, result) => sum + result.started, 0)).toBe(1);
      const { acceptDeadlineAt } = await readOrder(paid);
      expect(acceptDeadlineAt!.getTime() - Date.now()).toBeGreaterThan(290_000);
      expect(
        await prisma.outboxEvent.findMany({
          where: { aggregateId: { in: ids } },
          select: { aggregateId: true, eventType: true, availableAt: true },
        }),
      ).toEqual([
        {
          aggregateId: paid,
          eventType: 'order.acceptance_deadline',
          availableAt: acceptDeadlineAt,
        },
      ]);
      expect((await readOrder(unpaid)).acceptDeadlineAt).toBeNull();
      expect((await postStatus(app, restaurant, paid, 'ACCEPTED')).status).toBe(200);
    });

    it('continues with the other orders when one cannot be repaired', async () => {
      const failing = await paidOrder();
      const healthy = await paidOrder();
      await passDeadline(failing);
      await passDeadline(healthy);
      await prisma.$executeRawUnsafe(`
        CREATE FUNCTION fail_one_order() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.id = '${failing}' THEN RAISE EXCEPTION 'simulated failure'; END IF;
          RETURN NEW;
        END $$`);
      await prisma.$executeRawUnsafe(
        'CREATE TRIGGER fail_one BEFORE UPDATE ON orders FOR EACH ROW EXECUTE FUNCTION fail_one_order()',
      );
      try {
        expect(await repairAcceptanceDeadlines(prisma, 300)).toEqual({ expired: 1, started: 0 });
      } finally {
        await prisma.$executeRawUnsafe('DROP FUNCTION fail_one_order CASCADE');
      }
      expect((await readOrder(healthy)).opsAttentionReason).toBe('RESTAURANT_TIMEOUT');
      expect(await repairAcceptanceDeadlines(prisma, 300)).toEqual({ expired: 1, started: 0 });
    });

    it('runs with the maintenance of the worker', async () => {
      const id = await paidOrder();
      await passDeadline(id);
      const maintenance = startMaintenance({ prisma, redis, env });
      try {
        await waitFor(
          'the hand-over',
          async () => (await readOrder(id)).opsAttentionReason === 'RESTAURANT_TIMEOUT',
        );
      } finally {
        await maintenance.stop();
      }
    });
  });

  it('keeps the deadline when a second payment event arrives', async () => {
    const id = await paidOrder();
    const before = await readOrder(id);
    await passDeadline(id);
    await expireAcceptance(prisma, id);
    const again = await postPayment(
      app,
      env.WEBHOOK_SECRET,
      { id, total: before.totalPaise },
      `evt_${randomUUID()}`,
    );
    expect(again.status).toBe(200);
    expect((await readOrder(id)).opsAttentionReason).toBe('RESTAURANT_TIMEOUT');
    expect(
      await prisma.outboxEvent.count({
        where: { aggregateId: id, eventType: 'order.acceptance_deadline' },
      }),
    ).toBe(1);
  });
});
