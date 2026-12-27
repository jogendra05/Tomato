import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import {
  createOrderSchema,
  parseCreateOrder,
  parseOrderStatus,
  updateOrderStatusSchema,
} from '../src/modules/orders/order.schema.js';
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

describe('orders from clients that did not read the menu', () => {
  const restaurant_id = randomUUID();
  const parse = (body: object) => parseCreateOrder({ restaurant_id, ...body });

  it('need only the restaurant', () => {
    expect(parse({})).toEqual({ restaurant_id, items: [{ quantity: 1 }] });
    expect(parse({ items: null, delivery_address: { line1: '', lat: 12 } })).toEqual({
      restaurant_id,
      items: [{ quantity: 1 }],
    });
    expect(parse({ items: [{ name: 'Pizza' }] })).toEqual({
      restaurant_id,
      items: [{ name: 'Pizza', quantity: 1 }],
    });
  });

  it.each([
    ['another name for the quantity', { name: 'Pizza', qty: 2, price: 100 }, 'Pizza', 2],
    ['an ID that is not from the menu', { id: 'item-1', quantity: 2 }, 'item-1', 2],
    ['a made-up menu ID', { menu_item_id: 'item-1', quantity: '3' }, 'item-1', 3],
    ['a number as ID', { item_id: 7 }, '7', 1],
    ['a text', 'Pizza', 'Pizza', 1],
  ])('may describe an item with %s', (_case, item, name, quantity) => {
    expect(parse({ items: [item] }).items).toEqual([{ name, quantity }]);
  });

  it('may send the address in other forms', () => {
    const items = ['Pizza'];
    const place = { lat: 12.98, lng: 77.6 };
    expect(parse({ items, drop: place }).delivery_address).toEqual({
      line1: 'Address not given',
      ...place,
    });
    expect(parse({ items, address: 'MG Road' }).delivery_address).toEqual({ line1: 'MG Road' });
    expect(
      parse({ items, delivery_location: { latitude: 12.98, longitude: 77.6 } }).delivery_address,
    ).toMatchObject(place);
    expect(parse({ items, delivery_lat: 12.98, delivery_lng: '77.6' }).delivery_address).toEqual({
      line1: 'Address not given',
      ...place,
    });
    expect(
      parse({ items, delivery_address: { line1: 'MG Road', location: place } }).delivery_address,
    ).toEqual({ line1: 'MG Road', ...place });
    expect(parse({ items, restaurant_id: { id: restaurant_id } }).restaurant_id).toBe(
      restaurant_id,
    );
  });

  it('keep the documented form unchanged, so stored request hashes still match', () => {
    const order = {
      restaurant_id,
      items: [{ menu_item_id: randomUUID(), quantity: 1 }],
      delivery_address: { line1: 'Marine Drive', lat: 19.076, lng: 72.8777 },
    };
    expect(JSON.stringify(parseCreateOrder(order))).toBe(JSON.stringify(order));
  });

  it.each([
    ['no restaurant', { restaurant_id: undefined, items: ['Pizza'] }],
    ['an empty list', { items: [] }],
    ['a zero quantity', { items: [{ name: 'Pizza', quantity: 0 }] }],
    ['a negative quantity', { items: [{ name: 'Pizza', qty: -1 }] }],
    ['an impossible place', { items: ['Pizza'], drop: { lat: 200, lng: 77 } }],
  ])('are still refused with %s', (_case, body) => {
    expect(() => parse(body)).toThrow();
  });

  it('may write the status in lower case', () => {
    expect(parseOrderStatus({ status: 'ready' })).toEqual({ status: 'READY' });
    expect(() => parseOrderStatus({ status: 'done' })).toThrow();
  });
});
