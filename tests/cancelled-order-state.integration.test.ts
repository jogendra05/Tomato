import { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import { Redis } from 'ioredis';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import type { Env } from '../src/config/env.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  postOffer,
  postPayment,
  postPing,
  postStatus,
  requireTestEnv,
  seedActors,
  type SeededActors,
  type TempDatabase,
} from './helpers/integration.js';

/** G1-13: a cancelled order must not look queued, and staff must see that a refund is due. */
describe('cancelled orders', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let env: Env;
  let app: Express;
  let actors: SeededActors;

  beforeAll(async () => {
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
    env = integrationEnv(database.url);
    app = createApp({ env, prisma, redis });
  }, 60_000);

  afterAll(async () => {
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  beforeEach(async () => {
    // Capacity 2 with one other active delivery, so a double release would be visible.
    actors = await seedActors(app, { capacity: 2 });
    expect((await postPing(app, actors.riders[0]!, actors.near)).status).toBe(200);
  });

  const dispatch = (orderId: string) => handleDispatchRequested({ prisma, redis, env, orderId });
  const load = async () =>
    (await prisma.rider.findUniqueOrThrow({ where: { userId: actors.riders[0]!.id } })).activeLoad;

  async function expectCancelled(orderId: string, refundRequired: boolean): Promise<void> {
    const cancel = () =>
      postStatus(app, actors.restaurants[0]!, orderId, 'CANCELLED', 'out of stock');
    const responses = [await cancel(), await cancel()];
    const read = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${actors.restaurants[0]!.token}`);
    for (const response of [...responses, read]) {
      expect(response.status).toBe(200);
      expect(response.body).toMatchObject({
        status: 'CANCELLED',
        dispatch_status: 'NOT_QUEUED',
        refund_required: refundRequired,
        assigned_rider_id: null,
      });
    }
  }

  async function expectNeverDispatched(orderId: string): Promise<void> {
    const offers = await prisma.offer.count({ where: { orderId } });
    const loadBefore = await load();
    await dispatch(orderId);
    expect(await prisma.offer.count({ where: { orderId } })).toBe(offers);
    expect(await prisma.offer.count({ where: { orderId, status: 'PENDING' } })).toBe(0);
    expect(await load()).toBe(loadBefore);
    const order = await prisma.order.findUniqueOrThrow({ where: { id: orderId } });
    expect(order).toMatchObject({ dispatchStatus: 'NOT_QUEUED', nextDispatchAt: null });
  }

  it.each(['queued', 'waiting', 'pending offer', 'accepted offer'] as const)(
    'resets dispatch and releases capacity once when cancelled from READY with %s',
    async (stage) => {
      const other = await createOrderUntil(app, env, actors, 'READY');
      await dispatch(other.id);
      expect(await load()).toBe(1);

      const order = await createOrderUntil(app, env, actors, 'READY');
      if (stage === 'waiting') {
        await prisma.order.update({
          where: { id: order.id },
          data: { dispatchStatus: 'WAITING_FOR_RIDER', nextDispatchAt: new Date() },
        });
      }
      let offerId: string | undefined;
      if (stage === 'pending offer' || stage === 'accepted offer') {
        await dispatch(order.id);
        expect(await load()).toBe(2);
        const offer = await prisma.offer.findFirstOrThrow({ where: { orderId: order.id } });
        offerId = offer.id;
        if (stage === 'accepted offer') {
          expect((await postOffer(app, actors.riders[0]!, offer.id, 'accept')).status).toBe(200);
        }
      }

      await expectCancelled(order.id, true);
      expect(await load()).toBe(1);
      if (offerId) {
        const offer = await prisma.offer.findUniqueOrThrow({ where: { id: offerId } });
        expect(offer.status).toBe('CANCELLED');
        expect(offer.reservationReleasedAt).not.toBeNull();
        expect((await postOffer(app, actors.riders[0]!, offerId, 'accept')).status).toBe(409);
      }
      await expectNeverDispatched(order.id);
    },
  );

  it('flags a refund only once a cancelled order is paid', async () => {
    const order = await createOrderUntil(app, env, actors, 'PLACED');
    const customer = actors.customers[0]!;
    const cancelled = await postStatus(app, customer, order.id, 'CANCELLED');
    expect(cancelled.body).toMatchObject({ dispatch_status: 'NOT_QUEUED', refund_required: false });

    expect((await postPayment(app, env.WEBHOOK_SECRET, order)).status).toBe(200);
    const read = await request(app)
      .get(`/api/orders/${order.id}`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect(read.body).toMatchObject({
      status: 'CANCELLED',
      dispatch_status: 'NOT_QUEUED',
      refund_required: true,
    });
    await expectNeverDispatched(order.id);
  });

  it('reports no refund for orders that are not cancelled', async () => {
    const order = await createOrderUntil(app, env, actors, 'PLACED');
    expect(order.refund_required).toBe(false);
    expect((await postPayment(app, env.WEBHOOK_SECRET, order)).status).toBe(200);
    const accepted = await postStatus(app, actors.restaurants[0]!, order.id, 'ACCEPTED');
    expect(accepted.body.refund_required).toBe(false);
  });
});
