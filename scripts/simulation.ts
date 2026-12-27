import { createHmac, randomUUID } from 'node:crypto';

/** Drives complete orders through the public HTTP API and reports only what the API showed. */
export type SimulationOptions = {
  baseUrl: string;
  webhookSecret: string;
  orders: number;
  riders: number;
  restaurants: number;
  customers: number;
  capacity: number;
  /** Orders arrive evenly over this time. */
  durationSeconds: number;
  /** How long to wait for unfinished orders after the last one arrived. */
  settleSeconds: number;
  pingSeconds: number;
  offerPollMs: number;
  /** Time a rider takes to the restaurant, and again to the customer. */
  travelMs: number;
  maxTrackingP95Ms: number;
  scenario?: Partial<ScenarioOptions>;
};

/** Makes the workload less uniform. The defaults leave it exactly as it is without a scenario. */
export type ScenarioOptions = {
  /** Areas 3 km apart, each with an equal share of the riders, restaurants and customers. */
  zones: number;
  /** Share of all orders placed in the first area. The others share the rest equally. */
  hotPercent: number;
  /** Customers live up to this far from the usual address, in every direction. */
  spreadKm: number;
  /** Riders reject, or leave unanswered, this share of the offer lists they receive. */
  rejectPercent: number;
  ignorePercent: number;
  /** Riders decide about every offer on its own instead of about the whole list. */
  decideEach: boolean;
  /** Restaurants try to cancel this share of the orders shortly after READY. */
  cancelPercent: number;
};

export type Percentiles = { count: number; p50: number; p95: number; p99: number; max: number };

export type SimulationReport = {
  passed: boolean;
  /** Every acceptance criterion that was not met. */
  violations: string[];
  orders: {
    requested: number;
    created: number;
    paid: number;
    accepted: number;
    ready: number;
    assigned: number;
    picked_up: number;
    delivered: number;
    failed: number;
    pending: number;
  };
  /** Orders accepted by more than one rider. */
  duplicate_assignments: number;
  /** Accepted offers that took a rider over the capacity. */
  capacity_violations: number;
  /** Orders whose final rider is not the one who accepted. */
  assignment_mismatches: number;
  tracking: {
    streams: number;
    saw_delivered: number;
    closed_by_server: number;
    reconnects: number;
    locations: number;
    locations_after_end: number;
    repeated_or_backward: number;
    delivered_update_ms: Percentiles;
  };
  first_offer_ms: Percentiles;
  request_ms: Percentiles;
  /** What the scenario did. Missing if none was asked for. */
  scenario?: {
    cancelled: number;
    offers_accepted: number;
    offers_rejected: number;
    offers_ignored: number;
    /** Granted cancellations whose order or stream did not end as cancelled. */
    cancellations_undone: number;
    /** Offers accepted although the order was already cancelled. */
    accepted_after_cancel: number;
  };
  /** Failed requests by operation, HTTP status and error code. */
  errors: Record<string, number>;
  duration_ms: number;
};

type Actor = { id: string; token: string };
type Response = { status: number; body: unknown };

type TrackedOrder = {
  id: string;
  customer: Actor;
  /** Everyone who was told that the order is theirs. */
  riders: Set<string>;
  readyAtMs: number | null;
  offeredAtMs: number | null;
  deliverySentAtMs: number | null;
  reached: Set<'paid' | 'accepted' | 'ready' | 'picked_up'>;
  failed: boolean;
  /** The restaurant asked for a cancellation, and then: it was granted. */
  cancelling: boolean;
  cancelled: boolean;
  /** Set while the rider who accepted it still carries it. */
  holder: Set<string> | null;
  finalStatus: string | null;
  finalRiderId: string | null;
  stream: {
    lastSequence: number;
    sawDeliveredAtMs: number | null;
    sawCancelled: boolean;
    closed: boolean;
    task: Promise<void>;
  } | null;
};

const REQUEST_TIMEOUT_MS = 30_000;
const NEAR = { lat: 19.076, lng: 72.8777 };
const KM_PER_DEGREE = 111.32;
const ZONE_DISTANCE_KM = 3;

/** Repeatable random numbers, so that two runs place the same orders. */
function seededRandom(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state * 1_664_525 + 1_013_904_223) % 4_294_967_296;
    return state / 4_294_967_296;
  };
}

const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, ms);
  });

export function percentiles(values: number[]): Percentiles {
  const sorted = [...values].sort((left, right) => left - right);
  const at = (share: number): number =>
    Math.round(sorted[Math.max(0, Math.ceil(sorted.length * share) - 1)] ?? 0);
  return { count: sorted.length, p50: at(0.5), p95: at(0.95), p99: at(0.99), max: at(1) };
}

/** Compares the observed results with what must hold for every run. */
export function findViolations(
  report: Omit<SimulationReport, 'passed' | 'violations'>,
  maxTrackingP95Ms: number,
): string[] {
  const { orders, tracking } = report;
  const violations: string[] = [];
  const require = (holds: boolean, message: string): void => {
    if (!holds) {
      violations.push(message);
    }
  };
  require(orders.requested > 0, 'no orders were requested');
  const expected = orders.requested - (report.scenario?.cancelled ?? 0);
  require(orders.delivered ===
    expected, `${orders.delivered} of ${expected} orders were delivered`);
  require(orders.failed === 0, `${orders.failed} orders failed`);
  require(orders.pending === 0, `${orders.pending} orders did not finish in time`);
  require(report.duplicate_assignments ===
    0, `${report.duplicate_assignments} orders were assigned to more than one rider`);
  require(report.capacity_violations ===
    0, `riders exceeded their capacity ${report.capacity_violations} times`);
  require(report.assignment_mismatches ===
    0, `${report.assignment_mismatches} orders ended with a rider who did not accept them`);
  require(tracking.saw_delivered ===
    orders.delivered, `${tracking.saw_delivered} of ${orders.delivered} customers saw the delivery on their stream`);
  require(tracking.closed_by_server ===
    orders.delivered, `${tracking.closed_by_server} of ${orders.delivered} streams were closed after the delivery`);
  require(orders.delivered === 0 || tracking.locations > 0, 'customers never saw a rider location');
  const { cancellations_undone: undone = 0, accepted_after_cancel: late = 0 } =
    report.scenario ?? {};
  require(undone === 0, `${undone} cancelled orders or their streams did not end as cancelled`);
  require(late === 0, `${late} offers were accepted after the order was cancelled`);
  const outages = Object.entries(report.errors)
    .filter(([key]) => !/: HTTP 4\d\d/.test(key))
    .reduce((total, [, count]) => total + count, 0);
  require(outages === 0, `${outages} requests got a server error or no response`);
  require(tracking.locations_after_end ===
    0, `${tracking.locations_after_end} rider locations were sent after the delivery or cancellation`);
  require(tracking.repeated_or_backward ===
    0, `${tracking.repeated_or_backward} status updates were repeated or went backward`);
  require(tracking.delivered_update_ms.p95 <=
    maxTrackingP95Ms, `tracking p95 was ${tracking.delivered_update_ms.p95} ms, above ${maxTrackingP95Ms} ms`);
  return violations;
}

export async function runSimulation(options: SimulationOptions): Promise<SimulationReport> {
  const started = Date.now();
  const errors: Record<string, number> = {};
  const requestTimes: number[] = [];
  const orders = new Map<string, TrackedOrder>();
  let failedCreates = 0;
  let capacityViolations = 0;
  let reconnects = 0;
  let locations = 0;
  let locationsAfterEnd = 0;
  let repeatedOrBackward = 0;
  let cancelledOrders = 0;
  let acceptedAfterCancel = 0;
  const answers = { accepted: 0, rejected: 0, ignored: 0 };
  let stopping = false;
  const scenario: ScenarioOptions = {
    zones: 1,
    hotPercent: 0,
    spreadKm: 0,
    rejectPercent: 0,
    ignorePercent: 0,
    decideEach: false,
    cancelPercent: 0,
    ...options.scenario,
  };
  const random = seededRandom(20_261_226);
  const stopController = new AbortController();

  const countError = (operation: string, detail: string): void => {
    const key = `${operation}: ${detail}`;
    errors[key] = (errors[key] ?? 0) + 1;
  };

  /** Never throws. Status 0 means that no response arrived. */
  const call = async (
    operation: string,
    path: string,
    init: { token?: string; body?: string; headers?: Record<string, string>; method?: string } = {},
  ): Promise<Response> => {
    const sentAt = Date.now();
    let result: Response;
    try {
      const response = await fetch(`${options.baseUrl}${path}`, {
        method: init.method ?? (init.body === undefined ? 'GET' : 'POST'),
        headers: {
          ...(init.body === undefined ? {} : { 'Content-Type': 'application/json' }),
          ...(init.token === undefined ? {} : { Authorization: `Bearer ${init.token}` }),
          ...init.headers,
        },
        ...(init.body === undefined ? {} : { body: init.body }),
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      });
      const text = await response.text();
      result = { status: response.status, body: text ? (JSON.parse(text) as unknown) : null };
    } catch (error: unknown) {
      result = { status: 0, body: null };
      countError(operation, error instanceof Error ? error.name : 'unknown error');
    }
    requestTimes.push(Date.now() - sentAt);
    if (result.status !== 0 && result.status !== 200) {
      const code = (result.body as { error?: { code?: string } } | null)?.error?.code;
      countError(operation, `HTTP ${result.status} ${code ?? ''}`.trim());
    }
    return result;
  };

  type Area = {
    near: { lat: number; lng: number };
    riders: Actor[];
    customers: Actor[];
    menus: Array<{ restaurant: Actor; itemId: string }>;
  };
  const share = (total: number, index: number): number =>
    Math.floor(total / scenario.zones) + (index < total % scenario.zones ? 1 : 0);

  const createArea = async (index: number): Promise<Area> => {
    const near = { lat: NEAR.lat + (index * ZONE_DISTANCE_KM) / KM_PER_DEGREE, lng: NEAR.lng };
    const response = await call('create actors', '/api/eval/actors', {
      body: JSON.stringify({
        riders: share(options.riders, index),
        restaurants: share(options.restaurants, index),
        customers: share(options.customers, index),
        near,
        rider_capacity: options.capacity,
      }),
    });
    if (response.status !== 200) {
      throw new Error(
        `Could not create actors (HTTP ${response.status}). Is the API running with EVAL_ACTORS_ENABLED=true?`,
      );
    }
    const actors = response.body as Record<'riders' | 'restaurants' | 'customers', Actor[]>;
    const menus = await Promise.all(
      actors.restaurants.map(async (restaurant) => {
        const menu = await call('read menu', `/api/restaurants/${restaurant.id}/menu`);
        const item = (menu.body as { items?: Array<{ id: string }> } | null)?.items?.[0];
        if (!item) {
          throw new Error(`Restaurant ${restaurant.id} has no menu`);
        }
        return { restaurant, itemId: item.id };
      }),
    );
    return { near, riders: actors.riders, customers: actors.customers, menus };
  };
  const areas: Area[] = [];
  for (let index = 0; index < scenario.zones; index += 1) {
    areas.push(await createArea(index));
  }

  const readEvent = (order: TrackedOrder, block: string): void => {
    const event = /^event: ?(.*)$/m.exec(block)?.[1];
    const data = /^data: ?(.*)$/m.exec(block)?.[1];
    if (!event || !data || !order.stream) {
      return;
    }
    const { stream } = order;
    const payload = JSON.parse(data) as {
      status?: string;
      sequence?: number;
      rider_location?: unknown;
    };
    if (event === 'location' || (event === 'snapshot' && payload.rider_location)) {
      locations += 1;
      if (
        stream.sawDeliveredAtMs !== null ||
        stream.sawCancelled ||
        payload.status === 'DELIVERED' ||
        payload.status === 'CANCELLED'
      ) {
        locationsAfterEnd += 1;
      }
    }
    if (event === 'status' && payload.sequence !== undefined) {
      if (payload.sequence <= stream.lastSequence) {
        repeatedOrBackward += 1;
      }
      stream.lastSequence = Math.max(stream.lastSequence, payload.sequence);
    }
    if ((event === 'status' || event === 'snapshot') && payload.status === 'DELIVERED') {
      stream.sawDeliveredAtMs ??= Date.now();
    }
    if ((event === 'status' || event === 'snapshot') && payload.status === 'CANCELLED') {
      stream.sawCancelled = true;
    }
  };

  /** Follows one order as its customer, and reconnects until the delivery was seen. */
  const follow = async (order: TrackedOrder): Promise<void> => {
    const stream = order.stream!;
    for (let connects = 0; !stopping && !stream.closed; connects += 1) {
      if (connects > 0) {
        reconnects += 1;
        await sleep(1000);
      }
      try {
        const response = await fetch(`${options.baseUrl}/api/orders/${order.id}/track`, {
          headers: { Authorization: `Bearer ${order.customer.token}` },
          signal: stopController.signal,
        });
        if (response.status !== 200 || !response.body) {
          await response.body?.cancel();
          countError('track', `HTTP ${response.status}`);
          continue;
        }
        // A new stream starts with a snapshot, so its first status may repeat a known one.
        stream.lastSequence = 0;
        let buffer = '';
        const decoder = new TextDecoder();
        for await (const chunk of response.body) {
          buffer += decoder.decode(chunk, { stream: true });
          const blocks = buffer.split('\n\n');
          buffer = blocks.pop() ?? '';
          blocks.forEach((block) => {
            readEvent(order, block);
          });
        }
        stream.closed = stream.sawDeliveredAtMs !== null || stream.sawCancelled;
      } catch (error: unknown) {
        if (!stopping) {
          countError('track', error instanceof Error ? error.name : 'unknown error');
        }
      }
    }
  };

  const placeOrder = async (index: number): Promise<void> => {
    const { area, offset, cancels } = plans[index]!;
    const customer = area.customers[index % area.customers.length]!;
    const { restaurant, itemId } = area.menus[index % area.menus.length]!;
    const created = await call('create order', '/api/orders', {
      token: customer.token,
      headers: { 'Idempotency-Key': `sim-${randomUUID()}` },
      body: JSON.stringify({
        restaurant_id: restaurant.id,
        items: [{ menu_item_id: itemId, quantity: 1 }],
        delivery_address: {
          line1: 'Simulator Road',
          lat: area.near.lat + 0.01 + offset.lat,
          lng: area.near.lng + offset.lng,
        },
      }),
    });
    if (created.status !== 200) {
      failedCreates += 1;
      return;
    }
    const { id, total } = created.body as { id: string; total: number };
    const order: TrackedOrder = {
      id,
      customer,
      riders: new Set(),
      readyAtMs: null,
      offeredAtMs: null,
      deliverySentAtMs: null,
      reached: new Set(),
      failed: false,
      cancelling: false,
      cancelled: false,
      holder: null,
      finalStatus: null,
      finalRiderId: null,
      stream: null,
    };
    orders.set(id, order);
    order.stream = {
      lastSequence: 0,
      sawDeliveredAtMs: null,
      sawCancelled: false,
      closed: false,
      task: Promise.resolve(),
    };
    order.stream.task = follow(order);

    const webhook = JSON.stringify({
      id: `evt_${id}`,
      type: 'payment.succeeded',
      data: { order_id: id, amount: total },
    });
    const timestamp = Math.floor(Date.now() / 1000);
    const signature = createHmac('sha256', options.webhookSecret)
      .update(`${timestamp}.${webhook}`)
      .digest('hex');
    const paid = await call('payment webhook', '/api/payments/webhook', {
      headers: { 'X-Signature': `t=${timestamp},v1=${signature}` },
      body: webhook,
    });
    if (paid.status !== 200) {
      order.failed = true;
      return;
    }
    order.reached.add('paid');
    for (const [status, stage] of [
      ['ACCEPTED', 'accepted'],
      ['READY', 'ready'],
    ] as const) {
      // Taken before the request, because the offer can arrive before the response.
      if (status === 'READY') {
        order.readyAtMs = Date.now();
      }
      const response = await call(`set ${status}`, `/api/orders/${id}/status`, {
        token: restaurant.token,
        body: JSON.stringify({ status }),
      });
      if (response.status !== 200) {
        order.failed = true;
        return;
      }
      order.reached.add(stage);
    }
    if (cancels !== null) {
      await sleep(cancels.afterMs);
      // The server frees the rider's place before this response arrives.
      order.cancelling = true;
      order.holder?.delete(id);
      const response = await call('set CANCELLED', `/api/orders/${id}/status`, {
        token: restaurant.token,
        body: JSON.stringify({ status: 'CANCELLED', reason: 'Simulated cancellation' }),
      });
      order.cancelling = false;
      if (response.status === 200) {
        order.cancelled = true;
        cancelledOrders += 1;
      } else if (order.deliverySentAtMs === null) {
        // Refused, so its place was never free.
        order.holder?.add(id);
        if ((order.holder?.size ?? 0) > options.capacity) {
          capacityViolations += 1;
        }
      }
    }
  };

  const deliver = async (order: TrackedOrder, rider: Actor, held: Set<string>): Promise<void> => {
    await sleep(options.travelMs);
    const pickedUp = await call('set PICKED_UP', `/api/orders/${order.id}/status`, {
      token: rider.token,
      body: JSON.stringify({ status: 'PICKED_UP' }),
    });
    if (pickedUp.status !== 200) {
      order.failed ||= !order.cancelled && !order.cancelling;
      return;
    }
    order.reached.add('picked_up');
    await sleep(options.travelMs);
    order.deliverySentAtMs = Date.now();
    // The server may offer the free place to the rider before this response arrives.
    held.delete(order.id);
    const delivered = await call('set DELIVERED', `/api/orders/${order.id}/status`, {
      token: rider.token,
      body: JSON.stringify({ status: 'DELIVERED' }),
    });
    order.failed ||= delivered.status !== 200;
  };

  const runRider = async (
    rider: Actor,
    index: number,
    near: { lat: number; lng: number },
  ): Promise<void> => {
    const held = new Set<string>();
    const trips: Promise<void>[] = [];
    const ignored = new Set<string>();
    const decide = seededRandom(index + 1);
    decide();
    let sequence = 0;
    let nextPingAt = 0;
    while (!stopping) {
      if (Date.now() >= nextPingAt) {
        nextPingAt = Date.now() + options.pingSeconds * 1000;
        sequence += 1;
        await call('ping', `/api/riders/${rider.id}/location`, {
          token: rider.token,
          body: JSON.stringify({
            lat: near.lat + index * 0.0001 + (sequence % 10) * 0.00001,
            lng: near.lng + index * 0.0001,
            sequence,
          }),
        });
      }
      const listed = await call('list offers', `/api/riders/${rider.id}/offers`, {
        token: rider.token,
      });
      const all =
        (listed.body as { offers?: Array<{ offer_id: string; order_id: string }> } | null)
          ?.offers ?? [];
      const offers = all.filter((offer) => !ignored.has(offer.offer_id));
      // By default one answer for the whole list; decideEach also mixes answers within a batch.
      const choose = (): 'accept' | 'reject' | 'ignore' => {
        const roll = decide() * 100;
        if (roll < scenario.rejectPercent) {
          return 'reject';
        }
        return roll < scenario.rejectPercent + scenario.ignorePercent ? 'ignore' : 'accept';
      };
      const common = offers.length > 0 ? choose() : 'accept';
      for (const offer of offers) {
        const order = orders.get(offer.order_id);
        if (!order) {
          continue;
        }
        order.offeredAtMs ??= Date.now();
        const answer = scenario.decideEach ? choose() : common;
        if (answer === 'ignore') {
          ignored.add(offer.offer_id);
          answers.ignored += 1;
          continue;
        }
        if (answer === 'reject') {
          const rejected = await call(
            'reject offer',
            `/api/riders/${rider.id}/offers/${offer.offer_id}/reject`,
            { token: rider.token, method: 'POST' },
          );
          answers.rejected += rejected.status === 200 ? 1 : 0;
          continue;
        }
        const wasCancelled = order.cancelled;
        const accepted = await call(
          'accept offer',
          `/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,
          { token: rider.token, method: 'POST' },
        );
        if (accepted.status !== 200) {
          continue;
        }
        answers.accepted += 1;
        acceptedAfterCancel += wasCancelled ? 1 : 0;
        order.riders.add(rider.id);
        if (order.cancelled) {
          continue;
        }
        order.holder = held;
        // While a cancellation is on its way, its place may already be free again. If the
        // cancellation is refused, the order is added then.
        if (!order.cancelling) {
          held.add(order.id);
        }
        if (held.size > options.capacity) {
          capacityViolations += 1;
        }
        trips.push(deliver(order, rider, held));
      }
      await sleep(options.offerPollMs);
    }
    await Promise.all(trips);
  };

  // Riders start at different moments, as real ones would.
  const riderTasks = areas.flatMap((area) =>
    area.riders.map(async (rider, index) => {
      await sleep((index / area.riders.length) * options.offerPollMs);
      await runRider(rider, index, area.near);
    }),
  );

  // Decided before the first order, so that the workload does not depend on timing.
  const plans = Array.from({ length: options.orders }, (_, index) => {
    const hot = scenario.zones > 1 && random() * 100 < scenario.hotPercent;
    const area =
      scenario.hotPercent > 0 && scenario.zones > 1
        ? areas[hot ? 0 : 1 + (index % (scenario.zones - 1))]!
        : areas[index % areas.length]!;
    const angle = random() * 2 * Math.PI;
    const distance = (scenario.spreadKm * Math.sqrt(random())) / KM_PER_DEGREE;
    const cancels =
      random() * 100 < scenario.cancelPercent ? { afterMs: Math.floor(random() * 4000) } : null;
    return {
      area,
      offset: {
        lat: distance * Math.cos(angle),
        lng: (distance * Math.sin(angle)) / Math.cos((area.near.lat * Math.PI) / 180),
      },
      cancels,
    };
  });

  const arrivals: Promise<void>[] = [];
  const firstArrivalAt = Date.now();
  for (let index = 0; index < options.orders; index += 1) {
    const dueAt = firstArrivalAt + (index * options.durationSeconds * 1000) / options.orders;
    await sleep(Math.max(0, dueAt - Date.now()));
    arrivals.push(placeOrder(index));
  }
  await Promise.all(arrivals);

  const deadline = Date.now() + options.settleSeconds * 1000;
  const isFinished = (order: TrackedOrder): boolean =>
    order.failed || order.stream?.closed === true;
  while (Date.now() < deadline && ![...orders.values()].every(isFinished)) {
    await sleep(200);
  }
  stopping = true;
  stopController.abort();
  await Promise.all([...riderTasks, ...[...orders.values()].map((order) => order.stream?.task)]);

  // The API has the last word: a successful request alone does not prove the final state.
  const unread = [...orders.values()];
  await Promise.all(
    Array.from({ length: 10 }, async () => {
      for (let order = unread.pop(); order; order = unread.pop()) {
        const read = await call('read order', `/api/orders/${order.id}`, {
          token: order.customer.token,
        });
        const body = read.body as { status?: string; assigned_rider_id?: string | null } | null;
        order.finalStatus = read.status === 200 ? (body?.status ?? null) : null;
        order.finalRiderId = body?.assigned_rider_id ?? null;
      }
    }),
  );

  const all = [...orders.values()];
  const count = (matches: (order: TrackedOrder) => boolean): number => all.filter(matches).length;
  const isDelivered = (order: TrackedOrder): boolean => order.finalStatus === 'DELIVERED';
  const didFail = (order: TrackedOrder): boolean =>
    !isDelivered(order) && !order.cancelled && (order.failed || order.finalStatus === 'CANCELLED');
  const result = {
    orders: {
      requested: options.orders,
      created: all.length,
      paid: count((order) => order.reached.has('paid')),
      accepted: count((order) => order.reached.has('accepted')),
      ready: count((order) => order.reached.has('ready')),
      assigned: count((order) => order.riders.size > 0),
      picked_up: count((order) => order.reached.has('picked_up')),
      delivered: count(isDelivered),
      failed: failedCreates + count(didFail),
      pending: count((order) => !isDelivered(order) && !didFail(order) && !order.cancelled),
    },
    duplicate_assignments: count((order) => order.riders.size > 1),
    capacity_violations: capacityViolations,
    assignment_mismatches: count(
      (order) => order.finalRiderId !== null && !order.riders.has(order.finalRiderId),
    ),
    tracking: {
      streams: count((order) => order.stream !== null),
      saw_delivered: count((order) => order.stream?.sawDeliveredAtMs != null),
      closed_by_server: count(
        (order) => order.stream?.closed === true && order.stream.sawDeliveredAtMs !== null,
      ),
      reconnects,
      locations,
      locations_after_end: locationsAfterEnd,
      repeated_or_backward: repeatedOrBackward,
      delivered_update_ms: percentiles(
        all.flatMap((order) =>
          order.stream?.sawDeliveredAtMs != null && order.deliverySentAtMs !== null
            ? [order.stream.sawDeliveredAtMs - order.deliverySentAtMs]
            : [],
        ),
      ),
    },
    first_offer_ms: percentiles(
      all.flatMap((order) =>
        order.offeredAtMs !== null && order.readyAtMs !== null
          ? [order.offeredAtMs - order.readyAtMs]
          : [],
      ),
    ),
    request_ms: percentiles(requestTimes),
    ...(options.scenario
      ? {
          scenario: {
            cancelled: cancelledOrders,
            offers_accepted: answers.accepted,
            offers_rejected: answers.rejected,
            offers_ignored: answers.ignored,
            cancellations_undone: count(
              (order) =>
                order.cancelled &&
                (order.finalStatus !== 'CANCELLED' || order.stream?.closed !== true),
            ),
            accepted_after_cancel: acceptedAfterCancel,
          },
        }
      : {}),
    errors,
    duration_ms: Date.now() - started,
  };
  const violations = findViolations(result, options.maxTrackingP95Ms);
  return { passed: violations.length === 0, violations, ...result };
}
