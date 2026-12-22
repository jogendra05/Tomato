import { createHmac } from 'node:crypto';
import { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { VALID_ENV } from './helpers/valid-env.js';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const describeIntegration = databaseUrl ? describe : describe.skip;

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

describeIntegration('M3 orders, menu, and webhook gaps', () => {
  let prisma: PrismaClient;

  beforeAll(async () => {
    prisma = new PrismaClient({ datasources: { db: { url: databaseUrl } } });
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  async function seedActors() {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      EVAL_ACTORS_ENABLED: 'true',
    });
    const app = createApp({ env, prisma });
    const actors = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: 2,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });
    expect(actors.status).toBe(200);
    return { env, app, actors: actors.body };
  }

  async function createPaidReadyOrder() {
    const seeded = await seedActors();
    const restaurantId = seeded.actors.restaurants[0].id as string;
    const customerToken = seeded.actors.customers[0].token as string;
    const restaurantToken = seeded.actors.restaurants[0].token as string;
    const menu = await request(seeded.app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');

    const created = await request(seeded.app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `m3-${Date.now()}-${Math.random()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });
    expect(created.status).toBe(200);

    const webhookBody = JSON.stringify({
      id: `evt_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: created.body.total },
    });
    const paid = await request(seeded.app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(seeded.env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(paid.status).toBe(200);

    return { ...seeded, restaurantId, customerToken, restaurantToken, meal, created };
  }

  it('returns active menu items with id, name, paise price, and INR currency', async () => {
    const { app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;

    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    expect(menu.status).toBe(200);
    expect(Array.isArray(menu.body.items)).toBe(true);
    expect(menu.body.items.length).toBeGreaterThanOrEqual(2);

    for (const item of menu.body.items as Array<Record<string, unknown>>) {
      expect(Object.keys(item).sort()).toEqual(['currency', 'id', 'name', 'price']);
      expect(item.currency).toBe('INR');
      expect(typeof item.price).toBe('number');
    }

    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    const snack = menu.body.items.find((item: { name: string }) => item.name === 'Demo Snack');
    expect(meal.price).toBe(19900);
    expect(snack.price).toBe(9900);

    await prisma.menuItem.update({
      where: { id: snack.id },
      data: { isAvailable: false },
    });
    const filtered = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    expect(filtered.body.items.map((item: { name: string }) => item.name)).not.toContain(
      'Demo Snack',
    );
  });

  it('rejects unauthenticated, non-customer, missing-key, and invalid order creates', async () => {
    const { app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const restaurantToken = actors.restaurants[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];
    const body = {
      restaurant_id: restaurantId,
      items: [{ menu_item_id: meal.id, quantity: 1 }],
      delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
    };

    const missingAuth = await request(app)
      .post('/api/orders')
      .set('Idempotency-Key', 'no-auth')
      .send(body);
    expect(missingAuth.status).toBe(401);

    const restaurantCreate = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${restaurantToken}`)
      .set('Idempotency-Key', 'resto-create')
      .send(body);
    expect(restaurantCreate.status).toBe(403);

    const missingKey = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .send(body);
    expect(missingKey.status).toBe(422);

    const invalidQty = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', 'bad-qty')
      .send({ ...body, items: [{ menu_item_id: meal.id, quantity: 0 }] });
    expect(invalidQty.status).toBe(422);

    const unavailable = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', 'missing-item')
      .send({
        ...body,
        items: [{ menu_item_id: '11111111-1111-4111-8111-111111111111', quantity: 1 }],
      });
    expect(unavailable.status).toBe(422);
  });

  it('does not queue dispatch on payment and rejects illegal HTTP transitions', async () => {
    const { app, created, restaurantToken, customerToken } = await createPaidReadyOrder();

    const afterPay = await prisma.order.findUniqueOrThrow({ where: { id: created.body.id } });
    expect(afterPay.paymentStatus).toBe('SUCCEEDED');
    expect(afterPay.status).toBe('PLACED');
    expect(afterPay.dispatchStatus).toBe('NOT_QUEUED');
    const dispatchAfterPay = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'dispatch.requested' },
    });
    expect(dispatchAfterPay).toHaveLength(0);

    const skipReady = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'READY' });
    expect(skipReady.status).toBe(409);
    expect(skipReady.body.error.code).toBe('INVALID_ORDER_TRANSITION');

    const customerAccept = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${customerToken}`)
      .send({ status: 'ACCEPTED' });
    expect(customerAccept.status).toBe(403);

    const accepted = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'ACCEPTED' });
    expect(accepted.status).toBe(200);

    const ready = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'READY' });
    expect(ready.status).toBe(200);

    const illegalBack = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'ACCEPTED' });
    expect(illegalBack.status).toBe(409);
    expect(illegalBack.body.error.code).toBe('INVALID_ORDER_TRANSITION');

    const readyEvents = await prisma.orderEvent.findMany({
      where: { orderId: created.body.id, eventType: 'order.ready' },
    });
    const readyAgain = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'READY' });
    expect(readyAgain.status).toBe(200);
    const readyEventsAfter = await prisma.orderEvent.findMany({
      where: { orderId: created.body.id, eventType: 'order.ready' },
    });
    expect(readyEventsAfter).toHaveLength(readyEvents.length);
    const dispatchEvents = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'dispatch.requested' },
    });
    expect(dispatchEvents).toHaveLength(1);
  });

  it('enforces order read ownership for customer, restaurant, rider, and strangers', async () => {
    const { app, actors, created, restaurantToken } = await createPaidReadyOrder();
    const customerToken = actors.customers[0].token as string;
    const otherCustomerToken = actors.customers[1].token as string;
    const riderToken = actors.riders[0].token as string;

    const owner = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${customerToken}`);
    expect(owner.status).toBe(200);
    expect(owner.body.id).toBe(created.body.id);
    expect(owner.body.total).toBe(created.body.total);

    const restaurantRead = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${restaurantToken}`);
    expect(restaurantRead.status).toBe(200);

    const stranger = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${otherCustomerToken}`);
    expect(stranger.status).toBe(403);

    const unassignedRider = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${riderToken}`);
    expect(unassignedRider.status).toBe(403);

    const missingAuth = await request(app).get(`/api/orders/${created.body.id}`);
    expect(missingAuth.status).toBe(401);
  });

  it('rejects invalid webhook signatures, raw-body mismatches, and does not mark unpaid on amount mismatch', async () => {
    const { env, app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];

    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `hmac-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    const compactBody = JSON.stringify({
      id: `evt_hmac_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: created.body.total },
    });
    const prettyBody = JSON.stringify(JSON.parse(compactBody), null, 2);

    const missingSig = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .send(compactBody);
    expect(missingSig.status).toBe(400);

    const badSig = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook('wrong-webhook-secret', compactBody))
      .send(compactBody);
    expect(badSig.status).toBe(401);

    const rawMismatch = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, compactBody))
      .send(prettyBody);
    expect(rawMismatch.status).toBe(401);

    const staleTs = Math.floor(Date.now() / 1000) - 1000;
    const stale = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, compactBody, staleTs))
      .send(compactBody);
    expect(stale.status).toBe(401);

    const mismatchBody = JSON.stringify({
      id: `evt_mismatch_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: 1 },
    });
    const mismatch = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, mismatchBody))
      .send(mismatchBody);
    expect(mismatch.status).toBe(409);

    const stored = await prisma.order.findUniqueOrThrow({ where: { id: created.body.id } });
    expect(stored.paymentStatus).toBe('PENDING');
    expect(stored.dispatchStatus).toBe('NOT_QUEUED');
  });

  it('rejects concurrent reuse of the same idempotency key with different bodies', async () => {
    const { app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];
    const key = `race-diff-${Date.now()}`;
    const firstBody = {
      restaurant_id: restaurantId,
      items: [{ menu_item_id: meal.id, quantity: 1 }],
      delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
    };
    const secondBody = {
      ...firstBody,
      items: [{ menu_item_id: meal.id, quantity: 2 }],
    };

    const [first, second] = await Promise.all([
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customerToken}`)
        .set('Idempotency-Key', key)
        .send(firstBody),
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customerToken}`)
        .set('Idempotency-Key', key)
        .send(secondBody),
    ]);

    const statuses = [first.status, second.status].sort();
    expect(statuses).toEqual([200, 409]);
    const conflict = first.status === 409 ? first : second;
    expect(conflict.body.error.code).toBe('IDEMPOTENCY_KEY_REUSED');

    const stored = await prisma.order.count({
      where: { customerId: actors.customers[0].id as string, restaurantId },
    });
    expect(stored).toBe(1);
  });
});
