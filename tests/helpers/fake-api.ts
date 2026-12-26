import { spawn } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { repoRoot } from './process.js';

export type FakeBehaviour =
  | 'correct'
  /** Two riders are told that the same order is theirs. */
  | 'double-assignment'
  /** One rider may accept every order. */
  | 'over-capacity'
  /** The final rider is not the one who accepted. */
  | 'wrong-rider'
  | 'location-after-delivery'
  | 'no-locations'
  /** Repeats an old status on the stream. */
  | 'backward-status'
  /** Accepts the delivery, but never shows it on the stream. */
  | 'silent-delivery'
  | 'stream-stays-open'
  /** Orders become READY and stay so. */
  | 'never-offers'
  /** Every location ping gets HTTP 500, although streams show locations. */
  | 'failing-pings'
  /** Grants a cancellation and goes on with the order. */
  | 'undone-cancellation'
  | 'cancelled-stream-stays-open'
  /** Offers an order only after its cancellation, and lets a rider accept it. */
  | 'offers-cancelled-order'
  | 'location-after-cancellation';

type FakeOrder = {
  id: string;
  status: string;
  sequence: number;
  offeredTo: string[];
  riderId: string | null;
  streams: ServerResponse[];
};

/** The parts of the HTTP API that the simulator uses, in memory, correct or wrong on purpose. */
export async function startFakeApi(
  behaviour: FakeBehaviour,
  webhookSecret: string,
): Promise<{ url: string; close: () => Promise<void> }> {
  const orders = new Map<string, FakeOrder>();
  let riders: string[] = [];

  const actors = (count: number) =>
    Array.from({ length: count }, () => {
      const id = randomUUID();
      return { id, token: id };
    });
  const emit = (order: FakeOrder, event: string, data: object): void => {
    for (const stream of order.streams) {
      stream.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    }
  };
  const sendLocation = (order: FakeOrder): void =>
    emit(order, 'location', { rider_id: order.riderId, lat: 1, lng: 1, sequence: 1 });
  const move = (order: FakeOrder, status: string): void => {
    order.status = status;
    order.sequence += 1;
    if (status === 'DELIVERED' && behaviour === 'silent-delivery') {
      return;
    }
    emit(order, 'status', { status, sequence: order.sequence });
    if (behaviour === 'backward-status') {
      emit(order, 'status', { status, sequence: order.sequence });
    }
    if (status === 'DELIVERED') {
      if (behaviour === 'location-after-delivery') {
        sendLocation(order);
      }
      if (behaviour !== 'stream-stays-open') {
        order.streams.forEach((stream) => stream.end());
      }
    }
    if (status === 'CANCELLED') {
      if (behaviour === 'location-after-cancellation') {
        sendLocation(order);
      }
      order.offeredTo = behaviour === 'offers-cancelled-order' ? riders.slice(0, 1) : [];
      order.riderId = null;
      if (behaviour !== 'cancelled-stream-stays-open') {
        order.streams.forEach((stream) => stream.end());
      }
    }
  };

  const respond = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    let raw = '';
    for await (const chunk of req) {
      raw += String(chunk);
    }
    const json = (status: number, body: unknown): void => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(body));
    };
    const fail = (status: number, code: string): void => json(status, { error: { code } });
    const [, , group, id = '', action, offerId, answer] = (req.url ?? '').split('/');
    const order = orders.get(id);

    if (group === 'eval') {
      const counts = JSON.parse(raw) as Record<'riders' | 'restaurants' | 'customers', number>;
      const created = {
        riders: actors(counts.riders),
        restaurants: actors(counts.restaurants),
        customers: actors(counts.customers),
      };
      riders = created.riders.map((rider) => rider.id);
      return json(200, created);
    }
    if (group === 'restaurants') {
      return json(200, { items: [{ id: randomUUID() }] });
    }
    if (group === 'payments') {
      const [timestamp, signature] = String(req.headers['x-signature'])
        .split(',')
        .map((part) => part.split('=')[1]);
      const expected = createHmac('sha256', webhookSecret)
        .update(`${timestamp}.${raw}`)
        .digest('hex');
      return signature === expected ? json(200, { received: true }) : fail(401, 'UNAUTHORIZED');
    }
    if (group === 'orders' && !id) {
      const created: FakeOrder = {
        id: randomUUID(),
        status: 'PLACED',
        sequence: 1,
        offeredTo: [],
        riderId: null,
        streams: [],
      };
      orders.set(created.id, created);
      return json(200, { id: created.id, total: 100 });
    }
    if (group === 'orders' && order && action === 'track') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.write(`event: snapshot\ndata: ${JSON.stringify({ status: order.status })}\n\n`);
      order.streams.push(res);
      return;
    }
    if (group === 'orders' && order && action === 'status') {
      const { status } = JSON.parse(raw) as { status: string };
      if (order.status === 'CANCELLED') {
        return fail(409, 'INVALID_ORDER_TRANSITION');
      }
      if (status === 'CANCELLED' && behaviour === 'undone-cancellation') {
        return json(200, { status });
      }
      move(order, status);
      if (
        status === 'READY' &&
        behaviour !== 'never-offers' &&
        behaviour !== 'offers-cancelled-order'
      ) {
        const next = [...orders.keys()].indexOf(order.id) % riders.length;
        order.offeredTo =
          behaviour === 'double-assignment'
            ? riders.slice(0, 2)
            : [riders[behaviour === 'over-capacity' ? 0 : next]!];
      }
      return json(200, { status });
    }
    if (group === 'orders' && order) {
      const riderId = behaviour === 'wrong-rider' ? randomUUID() : order.riderId;
      return json(200, { status: order.status, assigned_rider_id: riderId });
    }
    if (group === 'riders' && action === 'location') {
      for (const own of orders.values()) {
        if (own.riderId === id && own.status !== 'DELIVERED' && behaviour !== 'no-locations') {
          sendLocation(own);
        }
      }
      return behaviour === 'failing-pings' ? fail(500, 'INTERNAL_ERROR') : json(200, {});
    }
    if (group === 'riders' && action === 'offers' && answer === 'accept') {
      const offered = orders.get(offerId ?? '')!;
      offered.offeredTo = offered.offeredTo.filter((rider) => rider !== id);
      offered.riderId = id;
      if (behaviour !== 'no-locations') {
        sendLocation(offered);
      }
      return json(200, { status: 'ASSIGNED' });
    }
    if (group === 'riders' && action === 'offers') {
      const offers = [...orders.values()]
        .filter((offered) => offered.offeredTo.includes(id))
        .map((offered) => ({ offer_id: offered.id, order_id: offered.id }));
      return json(200, { offers });
    }
    return fail(404, 'NOT_FOUND');
  };

  const server = createServer((req, res) => {
    void respond(req, res);
  });
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', resolve);
  });
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: async () => {
      server.closeAllConnections();
      await new Promise((resolve) => {
        server.close(resolve);
      });
    },
  };
}

export type SimulatorRun = { code: number | null; stdout: string; stderr: string };

/** `npm run simulate -- <args>` as its own process. */
export async function runSimulator(
  baseUrl: string,
  webhookSecret: string,
  args: Record<string, number>,
): Promise<SimulatorRun> {
  const child = spawn(
    process.execPath,
    [
      '--import',
      'tsx',
      path.join(repoRoot, 'scripts/simulate-load.ts'),
      '--base-url',
      baseUrl,
      ...Object.entries(args).flatMap(([name, value]) => [`--${name}`, String(value)]),
    ],
    { cwd: repoRoot, env: { PATH: process.env.PATH, WEBHOOK_SECRET: webhookSecret } },
  );
  const result: SimulatorRun = { code: null, stdout: '', stderr: '' };
  child.stdout.on('data', (chunk: Buffer) => {
    result.stdout += chunk.toString('utf8');
  });
  child.stderr.on('data', (chunk: Buffer) => {
    result.stderr += chunk.toString('utf8');
  });
  result.code = await new Promise((resolve) => {
    child.once('close', resolve);
  });
  return result;
}
