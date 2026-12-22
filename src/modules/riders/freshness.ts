export const DEFAULT_RIDER_OFFLINE_SECONDS = 60;

export function isRiderLocationFresh(
  lastSeenMs: number,
  nowMs: number,
  offlineSeconds: number = DEFAULT_RIDER_OFFLINE_SECONDS,
): boolean {
  if (!Number.isFinite(lastSeenMs) || !Number.isFinite(nowMs) || offlineSeconds <= 0) {
    return false;
  }
  return nowMs - lastSeenMs <= offlineSeconds * 1000;
}
