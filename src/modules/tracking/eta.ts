import type { OrderStatus } from '@prisma/client';

export type Coordinates = {
  lat: number;
  lng: number;
};

export type EtaConfig = {
  avgSpeedKmph: number;
  roadFactor: number;
  pickupBufferMinutes: number;
};

export type EtaInput = {
  status: OrderStatus;
  assignedRiderId: string | null;
  locationFresh: boolean;
  rider: Coordinates | null;
  restaurant: Coordinates;
  customer: Coordinates;
  config: EtaConfig;
  now?: Date;
};

export type EtaResult = {
  etaMinutes: number | null;
  estimatedDeliveryAt: string | null;
};

export const EARTH_RADIUS_KM = 6371;

function toRadians(degrees: number): number {
  return (degrees * Math.PI) / 180;
}

export function haversineDistanceKm(from: Coordinates, to: Coordinates): number {
  const dLat = toRadians(to.lat - from.lat);
  const dLng = toRadians(to.lng - from.lng);
  const fromLat = toRadians(from.lat);
  const toLat = toRadians(to.lat);
  const haversine =
    Math.sin(dLat / 2) ** 2 + Math.cos(fromLat) * Math.cos(toLat) * Math.sin(dLng / 2) ** 2;
  return 2 * EARTH_RADIUS_KM * Math.asin(Math.min(1, Math.sqrt(haversine)));
}

export function travelMinutes(distanceKm: number, config: EtaConfig): number {
  const adjustedDistanceKm = distanceKm * config.roadFactor;
  return (adjustedDistanceKm / config.avgSpeedKmph) * 60;
}

export function computeEta(input: EtaInput): EtaResult {
  if (
    !input.assignedRiderId ||
    !input.locationFresh ||
    !input.rider ||
    input.status === 'DELIVERED' ||
    input.status === 'CANCELLED'
  ) {
    return { etaMinutes: null, estimatedDeliveryAt: null };
  }

  let minutes: number;
  if (input.status === 'PICKED_UP') {
    minutes = travelMinutes(haversineDistanceKm(input.rider, input.customer), input.config);
  } else {
    minutes =
      travelMinutes(haversineDistanceKm(input.rider, input.restaurant), input.config) +
      input.config.pickupBufferMinutes +
      travelMinutes(haversineDistanceKm(input.restaurant, input.customer), input.config);
  }

  const etaMinutes = Math.max(0, Math.round(minutes));
  const now = input.now ?? new Date();
  return {
    etaMinutes,
    estimatedDeliveryAt: new Date(now.getTime() + etaMinutes * 60_000).toISOString(),
  };
}

export function etaChangedMaterially(
  previousMinutes: number | null,
  nextMinutes: number | null,
): boolean {
  if (previousMinutes === nextMinutes) {
    return false;
  }
  if (previousMinutes === null || nextMinutes === null) {
    return true;
  }
  return Math.abs(nextMinutes - previousMinutes) >= 1;
}
