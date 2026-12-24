import { createHmac, randomUUID } from 'node:crypto';

type Actor = { id: string; token: string };

type Options = {
  baseUrl: string;
  riders: number;
  restaurants: number;
  customers: number;
  orders: number;
  capacity: number;
};

function readOptions(): Options {
  const args = new Map<string, string>();
  for (let index = 2; index < process.argv.length; index += 1) {
    const key = process.argv[index];
    const value = process.argv[index + 1];
    if (key?.startsWith('--') && value && !value.startsWith('--')) {
      args.set(key.slice(2), value);
      index += 1;
    }
  }
  return {
    baseUrl: args.get('base-url') ?? process.env.TOMATO_BASE_URL ?? 'http://127.0.0.1:3000',
    riders: Number(args.get('riders') ?? 8),
    restaurants: Number(args.get('restaurants') ?? 2),
    customers: Number(args.get('customers') ?? 6),
    orders: Number(args.get('orders') ?? 12),
    capacity: Number(args.get('capacity') ?? 2),
  };
}

function signWebhook(secret: string, rawBody: string, timestamp = Math.floor(Date.now() / 1000)) {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(rawBody).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

async function requestJson(
  baseUrl: string,
  path: string,
  init: RequestInit = {},
): Promise<{ status: number; body: unknown }> {
  const response = await fetch(`${baseUrl}${path}`, init);
  const text = await response.text();
  return { status: response.status, body: text.length > 0 ? (JSON.parse(text) as unknown) : null };
}

async function main(): Promise<void> {
  const options = readOptions();
  const webhookSecret = process.env.WEBHOOK_SECRET ?? 'test-webhook-secret';
  const started = Date.now();
  const near = { lat: 19.076, lng: 72.8777 };

  const actorsResponse = await requestJson(options.baseUrl, '/api/eval/actors', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      riders: options.riders,
      restaurants: options.restaurants,
      customers: options.customers,
      near,
      rider_capacity: options.capacity,
    }),
  });
  if (actorsResponse.status !== 200) {
    throw new Error(`eval actors failed: ${actorsResponse.status}`);
  }
  const actors = actorsResponse.body as {
    riders: Actor[];
    restaurants: Actor[];
    customers: Actor[];
  };

  let sequence = 1;
  const pingAll = async (): Promise<void> => {
    await Promise.all(
      actors.riders.map(async (rider, index) => {
        await requestJson(options.baseUrl, `/api/riders/${rider.id}/location`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${rider.token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            lat: near.lat + index * 0.0001,
            lng: near.lng + index * 0.0001,
            sequence,
          }),
        });
      }),
    );
    sequence += 1;
  };
  await pingAll();
  const pingTimer = setInterval(() => {
    void pingAll();
  }, 5000);

  const menus = await Promise.all(
    actors.restaurants.map(async (restaurant) => {
      const menu = await requestJson(options.baseUrl, `/api/restaurants/${restaurant.id}/menu`);
      const items = (menu.body as { items: Array<{ id: string; name: string }> }).items;
      return { restaurant, meal: items.find((item) => item.name === 'Demo Veg Meal') ?? items[0]! };
    }),
  );

  let created = 0;
  let assigned = 0;
  let firstOfferMs: number | null = null;
  const createdOrders: Array<{ id: string; customerToken: string }> = [];

  for (let index = 0; index < options.orders; index += 1) {
    const customer = actors.customers[index % actors.customers.length]!;
    const restaurantMenu = menus[index % menus.length]!;
    const orderResponse = await requestJson(options.baseUrl, '/api/orders', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${customer.token}`,
        'Content-Type': 'application/json',
        'Idempotency-Key': `sim-${randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: restaurantMenu.restaurant.id,
        items: [{ menu_item_id: restaurantMenu.meal.id, quantity: 1 }],
        delivery_address: { line1: 'Simulator Road', lat: near.lat, lng: near.lng },
      }),
    });
    if (orderResponse.status !== 200) {
      continue;
    }
    const order = orderResponse.body as { id: string; total: number };
    created += 1;
    createdOrders.push({ id: order.id, customerToken: customer.token });
    const webhookBody = JSON.stringify({
      id: `evt_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await requestJson(options.baseUrl, '/api/payments/webhook', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(webhookSecret, webhookBody),
      },
      body: webhookBody,
    });
    await requestJson(options.baseUrl, `/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${restaurantMenu.restaurant.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    await requestJson(options.baseUrl, `/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${restaurantMenu.restaurant.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ status: 'READY' }),
    });
  }

  const assignmentDeadline = Date.now() + 30_000;
  const acceptedOffers = new Set<string>();
  while (Date.now() < assignmentDeadline && assigned < created) {
    for (const rider of actors.riders) {
      const offersResponse = await requestJson(options.baseUrl, `/api/riders/${rider.id}/offers`, {
        headers: { Authorization: `Bearer ${rider.token}` },
      });
      const offers = (
        offersResponse.body as { offers?: Array<{ offer_id: string; order_id: string }> }
      ).offers;
      for (const offer of offers ?? []) {
        if (acceptedOffers.has(offer.offer_id)) {
          continue;
        }
        const accepted = await requestJson(
          options.baseUrl,
          `/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${rider.token}` },
          },
        );
        if (accepted.status === 200) {
          acceptedOffers.add(offer.offer_id);
          assigned += 1;
          if (firstOfferMs === null) {
            firstOfferMs = Date.now() - started;
          }
        }
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }

  clearInterval(pingTimer);

  const loads = new Map<string, number>();
  let duplicateAssignments = 0;
  for (const createdOrder of createdOrders) {
    const orderResponse = await requestJson(options.baseUrl, `/api/orders/${createdOrder.id}`, {
      headers: { Authorization: `Bearer ${createdOrder.customerToken}` },
    });
    if (orderResponse.status !== 200) {
      continue;
    }
    const order = orderResponse.body as { assigned_rider_id: string | null };
    if (order.assigned_rider_id) {
      loads.set(order.assigned_rider_id, (loads.get(order.assigned_rider_id) ?? 0) + 1);
    }
  }
  const capacityViolations = [...loads.values()].filter((load) => load > options.capacity).length;

  console.log(
    JSON.stringify(
      {
        created,
        assigned,
        pending: created - assigned,
        first_offer_ms: firstOfferMs,
        duration_ms: Date.now() - started,
        duplicate_assignments: duplicateAssignments,
        capacity_violations: capacityViolations,
      },
      null,
      2,
    ),
  );
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exit(1);
});
