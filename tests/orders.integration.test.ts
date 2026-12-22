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

describeIntegration('orders and payments integration', () => {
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

  it('creates a priced order, rejects unpaid accept, then accepts after payment and queues dispatch on READY', async () => {
    const { env, app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const restaurantToken = actors.restaurants[0].token as string;

    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    expect(menu.status).toBe(200);
    const meal = menu.body.items.find((item: { name: string }) => item.name === 'Demo Veg Meal');
    expect(meal.price).toBe(19900);

    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `order-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 2 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    expect(created.status).toBe(200);
    expect(created.body.status).toBe('PLACED');
    expect(created.body.payment_status).toBe('PENDING');
    expect(created.body.total).toBe(39800);
    expect(created.body.currency).toBe('INR');

    const unpaid = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'ACCEPTED' });
    expect(unpaid.status).toBe(409);
    expect(unpaid.body.error.code).toBe('PAYMENT_REQUIRED');

    const webhookBody = JSON.stringify({
      id: `evt_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: 39800 },
    });
    const paid = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(paid.status).toBe(200);

    const replay = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(replay.status).toBe(409);
    expect(replay.body.error.code).toBe('WEBHOOK_REPLAYED');

    const accepted = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'ACCEPTED' });
    expect(accepted.status).toBe(200);
    expect(accepted.body.status).toBe('ACCEPTED');

    const ready = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'READY' });
    expect(ready.status).toBe(200);
    expect(ready.body.status).toBe('READY');
    expect(ready.body.dispatch_status).toBe('QUEUED');

    const readyAgain = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${restaurantToken}`)
      .send({ status: 'READY' });
    expect(readyAgain.status).toBe(200);
    expect(readyAgain.body.status).toBe('READY');

    const dispatchEvents = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'dispatch.requested' },
    });
    expect(dispatchEvents).toHaveLength(1);
    const dispatchPayload = dispatchEvents[0]?.payload as Record<string, unknown>;
    expect(dispatchPayload.causation_id).toEqual(expect.any(String));
    expect(String(dispatchPayload.causation_id).length).toBeGreaterThan(0);

    const paymentDispatch = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'payment.succeeded' },
    });
    expect(paymentDispatch).toHaveLength(1);
  });

  it('returns the original order for the same idempotency key and rejects a different body', async () => {
    const { app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];
    const key = `idem-${Date.now()}`;
    const body = {
      restaurant_id: restaurantId,
      items: [{ menu_item_id: meal.id, quantity: 1 }],
      delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
    };

    const first = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', key)
      .send(body);
    const second = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', key)
      .send(body);
    const conflict = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', key)
      .send({ ...body, items: [{ menu_item_id: meal.id, quantity: 2 }] });

    expect(first.status).toBe(200);
    expect(second.status).toBe(200);
    expect(second.body.id).toBe(first.body.id);
    expect(conflict.status).toBe(409);
    expect(conflict.body.error.code).toBe('IDEMPOTENCY_KEY_REUSED');
  });

  it('keeps a cancelled order cancelled after a late payment and sets refund_required', async () => {
    const { env, app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];

    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `cancel-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    const cancelled = await request(app)
      .post(`/api/orders/${created.body.id}/status`)
      .set('Authorization', `Bearer ${customerToken}`)
      .send({ status: 'CANCELLED' });
    expect(cancelled.status).toBe(200);
    expect(cancelled.body.status).toBe('CANCELLED');

    const webhookBody = JSON.stringify({
      id: `evt_late_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: created.body.total },
    });
    const paid = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(paid.status).toBe(200);

    const stored = await prisma.order.findUniqueOrThrow({ where: { id: created.body.id } });
    expect(stored.status).toBe('CANCELLED');
    expect(stored.paymentStatus).toBe('SUCCEEDED');
    expect(stored.refundRequired).toBe(true);

    const dispatchEvents = await prisma.outboxEvent.findMany({
      where: { aggregateId: created.body.id, eventType: 'dispatch.requested' },
    });
    expect(dispatchEvents).toHaveLength(0);
  });

  it('creates only one order when the same idempotency key is submitted concurrently', async () => {
    const { app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];
    const key = `race-${Date.now()}`;
    const body = {
      restaurant_id: restaurantId,
      items: [{ menu_item_id: meal.id, quantity: 1 }],
      delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
    };

    const [first, second] = await Promise.all([
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customerToken}`)
        .set('Idempotency-Key', key)
        .send(body),
      request(app)
        .post('/api/orders')
        .set('Authorization', `Bearer ${customerToken}`)
        .set('Idempotency-Key', key)
        .send(body),
    ]);

    expect(first.status).toBe(200);
    expect(second.status).toBe(200);
    expect(first.body.id).toBe(second.body.id);

    const stored = await prisma.order.count({
      where: { customerId: actors.customers[0].id, restaurantId },
    });
    expect(stored).toBe(1);
  });

  it('rejects webhook amount mismatch and cross-customer order reads', async () => {
    const { env, app, actors } = await seedActors();
    const restaurantId = actors.restaurants[0].id as string;
    const customerToken = actors.customers[0].token as string;
    const otherCustomerToken = actors.customers[1].token as string;
    const menu = await request(app).get(`/api/restaurants/${restaurantId}/menu`);
    const meal = menu.body.items[0];

    const created = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customerToken}`)
      .set('Idempotency-Key', `mismatch-${Date.now()}`)
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: meal.id, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    const webhookBody = JSON.stringify({
      id: `evt_bad_amount_${created.body.id}`,
      type: 'payment.succeeded',
      data: { order_id: created.body.id, amount: 1 },
    });
    const mismatch = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(env.WEBHOOK_SECRET, webhookBody))
      .send(webhookBody);
    expect(mismatch.status).toBe(409);
    expect(mismatch.body.error.code).toBe('AMOUNT_MISMATCH');

    const forbidden = await request(app)
      .get(`/api/orders/${created.body.id}`)
      .set('Authorization', `Bearer ${otherCustomerToken}`);
    expect(forbidden.status).toBe(403);
  });
});
