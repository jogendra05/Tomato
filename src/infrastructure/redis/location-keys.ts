export const RIDER_GEO_KEY = 'tomato:riders:geo';
export const RIDER_LAST_SEEN_KEY = 'tomato:riders:last_seen';
/** When the worker started watching Redis without a gap. Lost with the data, on purpose. */
export const RIDER_OBSERVATION_KEY = 'tomato:riders:observation';
export const WORKER_WAKE_CHANNEL = 'tomato:worker:wake';
export const TRACKING_EVENTS_CHANNEL = 'tomato:tracking:events';

export function riderLocationKey(riderId: string): string {
  return `tomato:riders:location:${riderId}`;
}
