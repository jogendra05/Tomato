import { randomUUID } from 'node:crypto';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { handleDispatchRequested } from '../src/modules/dispatch/dispatch.service.js';
import { captureLogs, openDispatchFixture, type DispatchFixture } from './helpers/dispatch.js';
import { signWebhook, uniqueNear, type SeededActors } from './helpers/integration.js';

/** A client that knows the project brief and nothing else: no menu, no address, no sequence. */
describe('a client that has read only the brief', () => {
  let fixture: DispatchFixture;
  let app: ReturnType<typeof createApp>;

  beforeAll(async () => {
    fixture = await openDispatchFixture(9, { EVAL_ACTORS_ENABLED: 'true' });
    app = createApp(fixture);
  }, 60_000);

  afterAll(async () => {
    await fixture?.close();
  }, 30_000);

  const post = (url: string, token: string, body: object = {}, key?: string) => {
    const call = request(app).post(url).set('Authorization', `Bearer ${token}`);
    return (key ? call.set('Idempotency-Key', key) : call).send(body);
  };

  it('can take an order from creation to delivery', async () => {
    const near = uniqueNear();
    const created = await request(app)
      .post('/api/eval/actors')
      .send({ riders: 1, restaurants: 1, customers: 1, near });
    expect(created.status).toBe(200);
    const actors = created.body as SeededActors;
    const [rider, restaurant, customer] = [
      actors.riders[0]!,
      actors.restaurants[0]!,
      actors.customers[0]!,
    ];
    expect(created.body.riders[0].capacity).toBe(2);
    expect((await post(`/api/riders/${rider.id}/location`, rider.token, near)).status).toBe(200);

    const body = { restaurant_id: restaurant.id, items: [{ name: 'Pizza', qty: 2, price: 5 }] };
    const key = randomUUID();
    const order = await post('/api/orders', customer.token, body, key);
    expect(order.status).toBe(200);
    // Priced from the menu, never from the request.
    expect(order.body).toMatchObject({ status: 'PLACED', total: 19_800 });
    expect((await post('/api/orders', customer.token, body, key)).body.id).toBe(order.body.id);
    const other = { ...body, items: [{ name: 'Burger' }] };
    expect((await post('/api/orders', customer.token, other, key)).status).toBe(409);
    const named = { ...body, items: ['demo veg meal'] };
    expect((await post('/api/orders', customer.token, named, randomUUID())).body.total).toBe(
      19_900,
    );

    const bare = await post(
      '/api/orders',
      customer.token,
      { restaurant_id: restaurant.id },
      randomUUID(),
    );
    expect(bare.body).toMatchObject({ status: 'PLACED', total: 9900 });

    const event = JSON.stringify({
      id: `evt_${key}`,
      type: 'payment.succeeded',
      data: { order_id: order.body.id, amount: order.body.total },
    });
    const paid = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(fixture.env.WEBHOOK_SECRET, event))
      .send(event);
    expect(paid.status).toBe(200);
    const status = async (token: string, value: string): Promise<number> =>
      (await post(`/api/orders/${order.body.id}/status`, token, { status: value })).status;
    expect(await status(restaurant.token, 'ACCEPTED')).toBe(200);
    expect(await status(restaurant.token, 'READY')).toBe(200);
    await handleDispatchRequested({ ...fixture, orderId: order.body.id, eventId: randomUUID() });

    const offers = await request(app)
      .get(`/api/riders/${rider.id}/offers`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(offers.body.offers).toMatchObject([{ order_id: order.body.id }]);
    const offerId = offers.body.offers[0].offer_id as string;
    expect(
      (await post(`/api/riders/${rider.id}/offers/${offerId}/accept`, rider.token)).status,
    ).toBe(200);
    const read = await request(app)
      .get(`/api/orders/${order.body.id}`)
      .set('Authorization', `Bearer ${customer.token}`);
    expect(read.body.eta_minutes).toBeGreaterThanOrEqual(1);
    expect(await status(rider.token, 'PICKED_UP')).toBe(200);
    expect(await status(rider.token, 'DELIVERED')).toBe(200);

    // Without an order ID, it is about the latest one.
    const answer = await post('/api/support/ask', customer.token, {
      question: 'where is my order?',
    });
    expect(answer.status).toBe(200);
    expect(answer.body.order_id).toBe(bare.body.id);
    expect(answer.body.facts.status).toBe('PLACED');
    const nobody = await request(app).post('/api/eval/actors').send({ customers: 1 });
    expect(
      (
        await post('/api/support/ask', nobody.body.customers[0].token, {
          question: 'where is my order?',
        })
      ).status,
    ).toBe(404);
  });

  it('is told, and leaves in the log, which fields were wrong, without their values', async () => {
    const created = await request(app).post('/api/eval/actors').send({ customers: 1 });
    const logs = captureLogs();
    try {
      const refused = await post(
        '/api/orders',
        created.body.customers[0].token,
        { restaurant_id: randomUUID(), items: [], note: 'private words' },
        randomUUID(),
      );
      expect(refused.status).toBe(422);
      expect(refused.body.error.details).toMatchObject([{ path: 'items' }]);
    } finally {
      logs.restore();
    }
    const [entry] = logs.records.filter((record) => record.msg === 'request rejected');
    expect(entry).toMatchObject({
      path: '/api/orders',
      status_code: 422,
      body_fields: ['restaurant_id', 'items', 'note'],
    });
    expect(JSON.stringify(entry)).not.toContain('private words');
  });
});
