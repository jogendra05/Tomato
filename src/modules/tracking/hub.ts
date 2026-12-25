import type { OrderStatus, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { TRACKING_EVENTS_CHANNEL } from '../../infrastructure/redis/location-keys.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { AppError } from '../../shared/errors/app-error.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { getLogger } from '../../shared/observability/logger.js';
import { etaChangedMaterially } from './eta.js';
import {
  parseOrderChanged,
  parseRiderLocationPubSub,
  parseStatusPubSub,
  type RiderLocationPubSub,
  type StatusPubSub,
  type TrackingSseEvent,
} from './events.js';
import { readRiderLocation } from './location-read.js';
import { isTrackingOver, readTrackedOrders, type TrackedOrder } from './order-state.js';
import { canTrackOrder, etaForOrder } from './snapshot.service.js';

const FRESHNESS_SWEEP_MS = 1000;
const SUBSCRIBER_PING_MS = 5000;
/** Orders read from PostgreSQL in one statement when streams are brought up to date. */
const REFRESH_BATCH_SIZE = 200;
const REFRESH_RETRY_BASE_MS = 1000;
const REFRESH_RETRY_MAX_MS = 10_000;

/** One open response. */
export type TrackingStream = {
  orderId: string;
  actor: AuthPrincipal;
  send: (event: TrackingSseEvent) => void;
  end: () => void;
};

type Location = {
  lat: number;
  lng: number;
  sequence: number;
  receivedAtMs: number;
  lastSeenMs: number;
};

export type TrackingSubscription = {
  /** Call once, right after the snapshot was sent. Sends what changed since it was read. */
  activate: (state: {
    order: TrackedOrder;
    location: Location | null;
    etaMinutes: number | null;
  }) => void;
  unsubscribe: () => void;
};

export type TrackingHub = {
  start: () => Promise<void>;
  subscribe: (stream: TrackingStream) => TrackingSubscription;
  subscriberCount: (orderId?: string) => number;
  close: () => Promise<void>;
};

type Listener = {
  stream: TrackingStream;
  /** Null until the snapshot was sent. */
  order: TrackedOrder | null;
  /** Newest status that arrived before the snapshot was sent. */
  early: StatusPubSub | null;
  location: Location | null;
  /** Newest location that waits until the order's state was read again. */
  held: RiderLocationPubSub | null;
  etaMinutes: number | null;
};

function addTo<T>(index: Map<string, Set<T>>, key: string, value: T): void {
  const entries = index.get(key) ?? new Set<T>();
  entries.add(value);
  index.set(key, entries);
}

function removeFrom<T>(index: Map<string, Set<T>>, key: string, value: T): void {
  const entries = index.get(key);
  entries?.delete(value);
  if (entries?.size === 0) {
    index.delete(key);
  }
}

/**
 * Fans order and location updates out to the open streams of this process. An order's state only
 * moves forward, by `sequence`, so repeated and late messages are dropped. Access is checked again
 * on every change, and a stream ends with its order.
 */
export function createTrackingHub(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
}): TrackingHub {
  const byOrder = new Map<string, Set<Listener>>();
  /** Only streams that may see this rider now. */
  const byRider = new Map<string, Set<Listener>>();
  /** Locations that arrived while a snapshot was being read. At most one per rider. */
  const earlyLocations = new Map<string, RiderLocationPubSub>();
  let waitingForSnapshot = 0;

  const toRefresh = new Set<string>();
  /** Orders in the statement that runs now. */
  let reading = new Set<string>();
  let refreshing = false;
  let refreshTimer: NodeJS.Timeout | undefined;

  let subscriber: Redis | undefined;
  let startPromise: Promise<void> | undefined;
  let timers: NodeJS.Timeout[] = [];
  let closed = false;

  function remove(listener: Listener): void {
    if (!byOrder.get(listener.stream.orderId)?.has(listener)) {
      return;
    }
    removeFrom(byOrder, listener.stream.orderId, listener);
    if (listener.order) {
      if (listener.order.assignedRiderId) {
        removeFrom(byRider, listener.order.assignedRiderId, listener);
      }
    } else {
      snapshotFinished();
    }
  }

  function end(listener: Listener): void {
    remove(listener);
    listener.stream.end();
  }

  function snapshotFinished(): void {
    waitingForSnapshot -= 1;
    if (waitingForSnapshot === 0) {
      earlyLocations.clear();
    }
  }

  function updateEta(listener: Listener, order: TrackedOrder, nowMs: number): void {
    const eta = etaForOrder(order, listener.location, options.env, nowMs);
    if (!etaChangedMaterially(listener.etaMinutes, eta.etaMinutes)) {
      return;
    }
    listener.etaMinutes = eta.etaMinutes;
    listener.stream.send({
      type: 'eta',
      order_id: order.id,
      eta_minutes: eta.etaMinutes,
      estimated_delivery_at: eta.estimatedDeliveryAt,
    });
  }

  function applyStatus(listener: Listener, status: StatusPubSub): void {
    const current = listener.order;
    if (!current) {
      if (!listener.early || status.sequence > listener.early.sequence) {
        listener.early = status;
      }
      return;
    }
    if (status.sequence <= current.sequence) {
      return;
    }

    const order: TrackedOrder = {
      ...current,
      status: status.status as OrderStatus,
      dispatchStatus: status.dispatch_status,
      assignedRiderId: status.assigned_rider_id,
      sequence: status.sequence,
    };
    // A rider who lost the order must not learn who has it now, so this comes before sending. A
    // cancelled order has no rider, and the former one may still be told that it is over.
    if (order.status !== 'CANCELLED' && !canTrackOrder(listener.stream.actor, order)) {
      end(listener);
      return;
    }

    const riderChanged = order.assignedRiderId !== current.assignedRiderId;
    if (riderChanged) {
      if (current.assignedRiderId) {
        removeFrom(byRider, current.assignedRiderId, listener);
      }
      if (order.assignedRiderId) {
        addTo(byRider, order.assignedRiderId, listener);
      }
      listener.location = null;
    }
    listener.order = order;
    listener.stream.send({
      type: 'status',
      order_id: order.id,
      status: order.status,
      dispatch_status: order.dispatchStatus,
      assigned_rider_id: order.assignedRiderId,
      sequence: order.sequence,
    });
    updateEta(listener, order, Date.now());
    if (isTrackingOver(order.status)) {
      end(listener);
      return;
    }
    if (riderChanged && order.assignedRiderId) {
      // Otherwise the client would see no position until the new rider's next ping.
      void showLastLocation(order.assignedRiderId);
    }
  }

  function applyLocation(listener: Listener, location: RiderLocationPubSub): void {
    const { order } = listener;
    if (!order || order.assignedRiderId !== location.rider_id) {
      return;
    }
    // The order may just have ended or changed its rider, so nothing is shown until that is known.
    if (toRefresh.has(order.id) || reading.has(order.id)) {
      listener.held = location;
      return;
    }
    const known = listener.location;
    // Redis accepts only newer pings. A lower sequence with a later time is a rider who started
    // again after Redis lost its data.
    if (
      known &&
      location.sequence <= known.sequence &&
      location.received_at_ms <= known.receivedAtMs
    ) {
      return;
    }
    listener.location = {
      lat: location.lat,
      lng: location.lng,
      sequence: location.sequence,
      receivedAtMs: location.received_at_ms,
      lastSeenMs: location.received_at_ms,
    };
    const nowMs = Date.now();
    const eta = etaForOrder(order, listener.location, options.env, nowMs);
    listener.stream.send({
      type: 'location',
      order_id: order.id,
      rider_id: location.rider_id,
      lat: location.lat,
      lng: location.lng,
      sequence: location.sequence,
      received_at: new Date(location.received_at_ms).toISOString(),
      eta_minutes: eta.etaMinutes,
      estimated_delivery_at: eta.estimatedDeliveryAt,
    });
    updateEta(listener, order, nowMs);
  }

  function showHeldLocations(orderId: string): void {
    for (const listener of byOrder.get(orderId) ?? []) {
      const { held } = listener;
      listener.held = null;
      if (held) {
        applyLocation(listener, held);
      }
    }
  }

  async function showLastLocation(riderId: string): Promise<void> {
    try {
      const last = await readRiderLocation(options.redis, riderId);
      if (!last) {
        return;
      }
      for (const listener of byRider.get(riderId) ?? []) {
        applyLocation(listener, {
          rider_id: riderId,
          lat: last.lat,
          lng: last.lng,
          sequence: last.sequence,
          received_at_ms: last.receivedAtMs,
        });
      }
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Location of a new rider not read; the next ping shows it');
    }
  }

  function handleMessage(message: string): void {
    let parsed: unknown;
    try {
      parsed = JSON.parse(message) as unknown;
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Tracking subscriber ignored invalid JSON');
      return;
    }

    const location = parseRiderLocationPubSub(parsed);
    if (location) {
      if (waitingForSnapshot > 0) {
        earlyLocations.set(location.rider_id, location);
      }
      for (const listener of byRider.get(location.rider_id) ?? []) {
        applyLocation(listener, location);
      }
      return;
    }
    const status = parseStatusPubSub(parsed);
    if (status) {
      // Copied, because a stream that ends leaves the set.
      for (const listener of [...(byOrder.get(status.order_id) ?? [])]) {
        applyStatus(listener, status);
      }
      return;
    }
    const changedOrderId = parseOrderChanged(parsed);
    if (changedOrderId) {
      refresh([changedOrderId]);
    }
  }

  /** Reads these orders from PostgreSQL, if anyone watches them, and sends what changed. */
  function refresh(orderIds: Iterable<string>): void {
    for (const orderId of orderIds) {
      if (byOrder.has(orderId)) {
        toRefresh.add(orderId);
      }
    }
    if (!refreshing && !refreshTimer) {
      void runRefresh(0);
    }
  }

  async function runRefresh(failures: number): Promise<void> {
    refreshing = true;
    refreshTimer = undefined;
    try {
      while (toRefresh.size > 0 && !closed) {
        reading = new Set([...toRefresh].slice(0, REFRESH_BATCH_SIZE));
        reading.forEach((orderId) => toRefresh.delete(orderId));
        const orders = await readTrackedOrders(options.prisma, [...reading]);
        for (const order of orders) {
          for (const listener of [...(byOrder.get(order.id) ?? [])]) {
            applyStatus(listener, {
              type: 'status',
              order_id: order.id,
              status: order.status,
              dispatch_status: order.dispatchStatus,
              assigned_rider_id: order.assignedRiderId,
              sequence: order.sequence,
            });
          }
        }
        const done = reading;
        reading = new Set();
        done.forEach(showHeldLocations);
        failures = 0;
      }
    } catch (error: unknown) {
      if (!closed) {
        getLogger().error(
          { err: error, orders: reading.size },
          'Tracking refresh failed; retrying',
        );
        reading.forEach((orderId) => {
          if (byOrder.has(orderId)) {
            toRefresh.add(orderId);
          }
        });
        refreshTimer = setTimeout(
          () => void runRefresh(failures + 1),
          Math.min(REFRESH_RETRY_MAX_MS, REFRESH_RETRY_BASE_MS * 2 ** failures),
        );
      }
    } finally {
      reading = new Set();
      refreshing = false;
    }
  }

  /** Withdraws the ETA when the rider goes silent. Uses only what the pings already brought. */
  function withdrawStaleEtas(): void {
    const nowMs = Date.now();
    for (const listeners of byRider.values()) {
      for (const listener of listeners) {
        if (
          listener.order &&
          listener.location &&
          listener.etaMinutes !== null &&
          !isRiderLocationFresh(
            listener.location.lastSeenMs,
            nowMs,
            options.env.RIDER_OFFLINE_SECONDS,
          )
        ) {
          updateEta(listener, listener.order, nowMs);
        }
      }
    }
  }

  async function openSubscriber(): Promise<void> {
    await connectRedis(options.redis);
    const client = options.redis.duplicate({ autoResubscribe: false });
    client.on('error', (error: unknown) => {
      getLogger().error({ err: error }, 'Tracking Redis subscriber error');
    });
    client.on('message', (_channel: string, message: string) => handleMessage(message));
    try {
      await connectRedis(client);
      await client.subscribe(TRACKING_EVENTS_CHANNEL);
    } catch (error: unknown) {
      client.disconnect();
      throw error;
    }
    if (closed) {
      client.disconnect();
      return;
    }
    subscriber = client;
    client.on('ready', () => {
      client.subscribe(TRACKING_EVENTS_CHANNEL).then(
        () => {
          // Messages sent while disconnected are lost, so every open stream is brought up to date.
          getLogger().info({ orders: byOrder.size }, 'Tracking resubscribed; refreshing streams');
          refresh(byOrder.keys());
        },
        (error: unknown) => {
          getLogger().error({ err: error }, 'Tracking subscription failed; reconnecting');
          client.disconnect(true);
        },
      );
    });

    timers = [
      setInterval(withdrawStaleEtas, FRESHNESS_SWEEP_MS),
      setInterval(() => {
        // Without this, a connection that died silently would look open and deliver nothing.
        if (client.status === 'ready') {
          client.ping().catch((error: unknown) => {
            if (!closed && client.status === 'ready') {
              getLogger().error({ err: error }, 'Tracking subscriber is stuck; reconnecting');
              client.disconnect(true);
            }
          });
        }
      }, SUBSCRIBER_PING_MS),
    ];
    timers.forEach((timer) => timer.unref());
  }

  return {
    async start(): Promise<void> {
      if (closed) {
        throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'Order tracking is shutting down.');
      }
      startPromise ??= openSubscriber().catch((error: unknown) => {
        startPromise = undefined;
        throw error;
      });
      await startPromise;
    },
    subscribe(stream: TrackingStream): TrackingSubscription {
      const listener: Listener = {
        stream,
        order: null,
        early: null,
        location: null,
        held: null,
        etaMinutes: null,
      };
      addTo(byOrder, stream.orderId, listener);
      waitingForSnapshot += 1;
      return {
        activate: ({ order, location, etaMinutes }) => {
          if (listener.order || !byOrder.get(stream.orderId)?.has(listener)) {
            return;
          }
          listener.order = order;
          listener.location = location;
          listener.etaMinutes = etaMinutes;
          if (order.assignedRiderId) {
            addTo(byRider, order.assignedRiderId, listener);
          }
          const earlyLocation = order.assignedRiderId && earlyLocations.get(order.assignedRiderId);
          snapshotFinished();
          if (isTrackingOver(order.status)) {
            end(listener);
            return;
          }
          if (earlyLocation) {
            applyLocation(listener, earlyLocation);
          }
          if (listener.early) {
            applyStatus(listener, listener.early);
          }
        },
        unsubscribe: () => remove(listener),
      };
    },
    subscriberCount(orderId?: string): number {
      if (orderId) {
        return byOrder.get(orderId)?.size ?? 0;
      }
      return [...byOrder.values()].reduce((total, listeners) => total + listeners.size, 0);
    },
    async close(): Promise<void> {
      closed = true;
      timers.forEach((timer) => clearInterval(timer));
      clearTimeout(refreshTimer);
      for (const listeners of [...byOrder.values()]) {
        for (const listener of [...listeners]) {
          end(listener);
        }
      }
      await startPromise?.catch(() => undefined);
      subscriber?.disconnect();
      subscriber = undefined;
    },
  };
}
