import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { createOrderSchema, updateOrderStatusSchema } from '../src/modules/orders/order.schema.js';
import { webhookSchema } from '../src/modules/payments/webhook.service.js';

describe('unknown request fields', () => {
  it('are ignored when an order is created and never reach the order', () => {
    const order = {
      restaurant_id: randomUUID(),
      items: [{ menu_item_id: randomUUID(), quantity: 1 }],
      delivery_address: { line1: 'Marine Drive', lat: 19.076, lng: 72.8777 },
    };
    expect(
      createOrderSchema.parse({
        ...order,
        total: 1,
        status: 'DELIVERED',
        items: [{ ...order.items[0], price: 1 }],
        delivery_address: { ...order.delivery_address, city: 'Mumbai' },
      }),
    ).toEqual(order);
  });

  it('are ignored in status changes and payment events', () => {
    expect(updateOrderStatusSchema.parse({ status: 'READY', note: 'x' })).toEqual({
      status: 'READY',
    });
    const event = {
      id: 'evt_1',
      type: 'payment.succeeded',
      data: { order_id: randomUUID(), amount: 9900 },
    };
    expect(
      webhookSchema.parse({ ...event, created: 1, data: { ...event.data, currency: 'INR' } }),
    ).toEqual(event);
  });
});
