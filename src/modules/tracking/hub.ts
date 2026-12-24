import type { OrderStatus } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { TRACKING_EVENTS_CHANNEL } from '../../infrastructure/redis/location-keys.js';
import { connectRedis } from '../../infrastructure/redis/client.js';
import { readRiderLastSeenMs } from '../../infrastructure/redis/location-update.js';
import { isRiderLocationFresh } from '../riders/freshness.js';
import { getLogger } from '../../shared/observability/logger.js';
import { computeEta, etaChangedMaterially } from './eta.js';
import { parseRiderLocationPubSub, parseStatusPubSub, type TrackingSseEvent } from './events.js';
import { etaConfigFromEnv, type AuthorizedTrackingOrder } from './snapshot.service.js';

const FRESHNESS_SWEEP_MS = 1000;

export type TrackingListener = {
  order: AuthorizedTrackingOrder;
  lastEtaMinutes: number | null;
  lastLocationSequence: number | null;
  lastRiderLocation: {
    lat: number;
    lng: number;
    receivedAtMs: number;
    lastSeenMs: number;
  } | null;
  buffering: boolean;
  buffer: TrackingSseEvent[];
  send: (event: TrackingSseEvent) => void;
};

export type TrackingHub = {
  start: () => Promise<void>;
  subscribe: (listener: TrackingListener) => () => void;
  subscriberCount: (orderId?: string) => number;
  close: () => Promise<void>;
};

export function createTrackingHub(options: { redis: Redis; env: Env }): TrackingHub {
  const listeners = new Map<string, Set<TrackingListener>>();
  let subscriber: Redis | undefined;
  let startPromise: Promise<void> | undefined;
  let freshnessTimer: NodeJS.Timeout | undefined;
  let freshnessSweep: Promise<void> | undefined;
  let closed = false;

  function addListener(listener: TrackingListener): void {
    const current = listeners.get(listener.order.id) ?? new Set<TrackingListener>();
    current.add(listener);
    listeners.set(listener.order.id, current);
  }

  function removeListener(listener: TrackingListener): void {
    const current = listeners.get(listener.order.id);
    if (!current) {
      return;
    }
    current.delete(listener);
    if (current.size === 0) {
      listeners.delete(listener.order.id);
    }
  }

  function emit(listener: TrackingListener, event: TrackingSseEvent): void {
    if (listener.buffering) {
      listener.buffer.push(event);
      return;
    }
    listener.send(event);
  }

  function emitEtaIfNeeded(
    listener: TrackingListener,
    nextMinutes: number | null,
    estimatedDeliveryAt: string | null,
  ): void {
    if (!etaChangedMaterially(listener.lastEtaMinutes, nextMinutes)) {
      return;
    }
    listener.lastEtaMinutes = nextMinutes;
    emit(listener, {
      type: 'eta',
      order_id: listener.order.id,
      eta_minutes: nextMinutes,
      estimated_delivery_at: estimatedDeliveryAt,
    });
  }

  function recomputeListenerEta(listener: TrackingListener, nowMs: number): void {
    const location = listener.lastRiderLocation;
    const locationFresh =
      location !== null &&
      isRiderLocationFresh(location.lastSeenMs, nowMs, options.env.RIDER_OFFLINE_SECONDS);
    const eta = computeEta({
      status: listener.order.status,
      assignedRiderId: listener.order.assignedRiderId,
      locationFresh,
      rider: location ? { lat: location.lat, lng: location.lng } : null,
      restaurant: { lat: listener.order.restaurantLat, lng: listener.order.restaurantLng },
      customer: { lat: listener.order.deliveryLat, lng: listener.order.deliveryLng },
      config: etaConfigFromEnv(options.env),
      now: new Date(nowMs),
    });
    emitEtaIfNeeded(listener, eta.etaMinutes, eta.estimatedDeliveryAt);
  }

  function handleLocation(payload: unknown): void {
    const location = parseRiderLocationPubSub(payload);
    if (!location) {
      return;
    }

    const nowMs = Date.now();
    for (const orderListeners of listeners.values()) {
      for (const listener of orderListeners) {
        if (listener.order.assignedRiderId !== location.rider_id) {
          continue;
        }
        if (
          listener.lastLocationSequence !== null &&
          location.sequence <= listener.lastLocationSequence
        ) {
          continue;
        }

        listener.lastLocationSequence = location.sequence;
        listener.lastRiderLocation = {
          lat: location.lat,
          lng: location.lng,
          receivedAtMs: location.received_at_ms,
          lastSeenMs: location.received_at_ms,
        };

        const locationFresh = isRiderLocationFresh(
          location.received_at_ms,
          nowMs,
          options.env.RIDER_OFFLINE_SECONDS,
        );
        const eta = computeEta({
          status: listener.order.status,
          assignedRiderId: listener.order.assignedRiderId,
          locationFresh,
          rider: { lat: location.lat, lng: location.lng },
          restaurant: { lat: listener.order.restaurantLat, lng: listener.order.restaurantLng },
          customer: { lat: listener.order.deliveryLat, lng: listener.order.deliveryLng },
          config: etaConfigFromEnv(options.env),
          now: new Date(nowMs),
        });

        emit(listener, {
          type: 'location',
          order_id: listener.order.id,
          rider_id: location.rider_id,
          lat: location.lat,
          lng: location.lng,
          sequence: location.sequence,
          received_at: new Date(location.received_at_ms).toISOString(),
          eta_minutes: eta.etaMinutes,
          estimated_delivery_at: eta.estimatedDeliveryAt,
        });
        emitEtaIfNeeded(listener, eta.etaMinutes, eta.estimatedDeliveryAt);
      }
    }
  }

  function handleStatus(payload: unknown): void {
    const status = parseStatusPubSub(payload);
    if (!status) {
      return;
    }
    const orderListeners = listeners.get(status.order_id);
    if (!orderListeners) {
      return;
    }

    for (const listener of orderListeners) {
      listener.order = {
        ...listener.order,
        status: status.status as OrderStatus,
        dispatchStatus: status.dispatch_status,
        assignedRiderId: status.assigned_rider_id,
      };
      if (!status.assigned_rider_id) {
        listener.lastRiderLocation = null;
        listener.lastLocationSequence = null;
      }
      emit(listener, {
        type: 'status',
        order_id: status.order_id,
        status: status.status,
        dispatch_status: status.dispatch_status,
        assigned_rider_id: status.assigned_rider_id,
        sequence: status.sequence,
      });
      recomputeListenerEta(listener, Date.now());
    }
  }

  async function sweepStaleLocations(): Promise<void> {
    if (closed || listeners.size === 0) {
      return;
    }

    const riderIds = new Set<string>();
    for (const orderListeners of listeners.values()) {
      for (const listener of orderListeners) {
        if (listener.order.assignedRiderId && listener.lastEtaMinutes !== null) {
          riderIds.add(listener.order.assignedRiderId);
        }
      }
    }
    if (riderIds.size === 0) {
      return;
    }

    const lastSeenByRider = new Map<string, number | null>();
    try {
      await connectRedis(options.redis);
      await Promise.all(
        [...riderIds].map(async (riderId) => {
          lastSeenByRider.set(riderId, await readRiderLastSeenMs(options.redis, riderId));
        }),
      );
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Tracking freshness sweep could not read Redis last-seen');
      return;
    }

    const nowMs = Date.now();
    for (const orderListeners of listeners.values()) {
      for (const listener of orderListeners) {
        const riderId = listener.order.assignedRiderId;
        if (!riderId || listener.lastEtaMinutes === null) {
          continue;
        }
        const lastSeenMs = lastSeenByRider.get(riderId) ?? null;
        if (listener.lastRiderLocation) {
          listener.lastRiderLocation = {
            ...listener.lastRiderLocation,
            lastSeenMs: lastSeenMs ?? listener.lastRiderLocation.lastSeenMs,
          };
        }
        if (
          lastSeenMs === null ||
          !isRiderLocationFresh(lastSeenMs, nowMs, options.env.RIDER_OFFLINE_SECONDS)
        ) {
          recomputeListenerEta(listener, nowMs);
        }
      }
    }
  }

  function scheduleFreshnessSweep(): void {
    if (freshnessTimer || closed) {
      return;
    }
    freshnessTimer = setInterval(() => {
      if (freshnessSweep) {
        return;
      }
      freshnessSweep = sweepStaleLocations().finally(() => {
        freshnessSweep = undefined;
      });
    }, FRESHNESS_SWEEP_MS);
    freshnessTimer.unref();
  }

  async function start(): Promise<void> {
    if (closed) {
      throw new Error('Tracking hub is closed');
    }
    if (startPromise) {
      await startPromise;
      return;
    }

    startPromise = (async () => {
      await connectRedis(options.redis);
      subscriber = options.redis.duplicate();
      subscriber.on('error', (error: unknown) => {
        getLogger().error({ err: error }, 'Tracking Redis subscriber error');
      });
      if (subscriber.status !== 'ready') {
        await subscriber.connect();
      }
      subscriber.on('message', (_channel: string, message: string) => {
        let parsed: unknown;
        try {
          parsed = JSON.parse(message) as unknown;
        } catch (error: unknown) {
          getLogger().warn({ err: error }, 'Tracking subscriber ignored invalid JSON');
          return;
        }
        handleStatus(parsed);
        handleLocation(parsed);
      });
      await subscriber.subscribe(TRACKING_EVENTS_CHANNEL);
      scheduleFreshnessSweep();
    })();

    try {
      await startPromise;
    } catch (error: unknown) {
      startPromise = undefined;
      if (subscriber) {
        subscriber.disconnect();
        subscriber = undefined;
      }
      throw error;
    }
  }

  return {
    start,
    subscribe(listener: TrackingListener): () => void {
      addListener(listener);
      return () => {
        removeListener(listener);
      };
    },
    subscriberCount(orderId?: string): number {
      if (orderId) {
        return listeners.get(orderId)?.size ?? 0;
      }
      let total = 0;
      for (const orderListeners of listeners.values()) {
        total += orderListeners.size;
      }
      return total;
    },
    async close(): Promise<void> {
      closed = true;
      if (freshnessTimer) {
        clearInterval(freshnessTimer);
        freshnessTimer = undefined;
      }
      if (freshnessSweep) {
        await freshnessSweep;
      }
      listeners.clear();
      const current = subscriber;
      subscriber = undefined;
      startPromise = undefined;
      if (!current) {
        return;
      }
      try {
        await current.unsubscribe(TRACKING_EVENTS_CHANNEL);
        await current.quit();
      } catch (error: unknown) {
        getLogger().warn({ err: error }, 'Tracking Redis subscriber close failed');
        current.disconnect();
      }
    },
  };
}
