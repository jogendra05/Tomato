const OUTBOX_BACKOFF_BASE_MS = 1000;
const OUTBOX_BACKOFF_CAP_MS = 60_000;

export function nextOutboxDelayMs(
  attemptCount: number,
  random: () => number = Math.random,
): number {
  const exponent = Math.max(0, attemptCount - 1);
  const uncapped = OUTBOX_BACKOFF_BASE_MS * 2 ** exponent;
  const delay = Math.min(OUTBOX_BACKOFF_CAP_MS, uncapped);
  const jitter = Math.floor(random() * Math.min(1000, Math.max(1, delay * 0.2)));
  return delay + jitter;
}

export function truncateOutboxError(error: unknown, maxLength = 500): string {
  const message = error instanceof Error ? error.message : String(error);
  if (message.length <= maxLength) {
    return message;
  }
  return message.slice(0, maxLength);
}
