export const RIDER_GEO_KEY = 'tomato:riders:geo';
export const RIDER_LAST_SEEN_KEY = 'tomato:riders:last_seen';
export const TRACKING_EVENTS_CHANNEL = 'tomato:tracking:events';

export function riderLocationKey(riderId: string): string {
  return `tomato:riders:location:${riderId}`;
}
