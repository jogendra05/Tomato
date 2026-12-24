export type TrackingLocationEvent = {
  type: 'location';
  order_id: string;
  rider_id: string;
  lat: number;
  lng: number;
  sequence: number;
  received_at: string;
  eta_minutes: number | null;
  estimated_delivery_at: string | null;
};

export type TrackingStatusEvent = {
  type: 'status';
  order_id: string;
  status: string;
  dispatch_status: string;
  assigned_rider_id: string | null;
  sequence: number | null;
};

export type TrackingEtaEvent = {
  type: 'eta';
  order_id: string;
  eta_minutes: number | null;
  estimated_delivery_at: string | null;
};

export type TrackingSseEvent = TrackingLocationEvent | TrackingStatusEvent | TrackingEtaEvent;

export type RiderLocationPubSub = {
  rider_id: string;
  lat: number;
  lng: number;
  sequence: number;
  received_at_ms: number;
};

export type StatusPubSub = {
  type: 'status';
  order_id: string;
  status: string;
  dispatch_status: string;
  assigned_rider_id: string | null;
  sequence: number | null;
};

function isFiniteNumber(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value);
}

export function parseRiderLocationPubSub(value: unknown): RiderLocationPubSub | null {
  if (typeof value !== 'object' || value === null) {
    return null;
  }
  const record = value as Record<string, unknown>;
  if (
    typeof record.rider_id !== 'string' ||
    !isFiniteNumber(record.lat) ||
    !isFiniteNumber(record.lng) ||
    !isFiniteNumber(record.sequence) ||
    !isFiniteNumber(record.received_at_ms)
  ) {
    return null;
  }
  return {
    rider_id: record.rider_id,
    lat: record.lat,
    lng: record.lng,
    sequence: record.sequence,
    received_at_ms: record.received_at_ms,
  };
}

export function parseStatusPubSub(value: unknown): StatusPubSub | null {
  if (typeof value !== 'object' || value === null) {
    return null;
  }
  const record = value as Record<string, unknown>;
  if (record.type !== 'status' || typeof record.order_id !== 'string') {
    return null;
  }
  if (typeof record.status !== 'string' || typeof record.dispatch_status !== 'string') {
    return null;
  }
  const assigned =
    record.assigned_rider_id === null || typeof record.assigned_rider_id === 'string'
      ? record.assigned_rider_id
      : null;
  const sequence =
    record.sequence === null || isFiniteNumber(record.sequence) ? record.sequence : null;
  return {
    type: 'status',
    order_id: record.order_id,
    status: record.status,
    dispatch_status: record.dispatch_status,
    assigned_rider_id: assigned,
    sequence,
  };
}
