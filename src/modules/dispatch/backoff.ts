export function nextDispatchDelayMs(
  attemptCount: number,
  baseSeconds: number,
  maxSeconds: number,
  random: () => number = Math.random,
): number {
  const exponent = Math.max(0, attemptCount - 1);
  const uncapped = baseSeconds * 1000 * 2 ** exponent;
  const delay = Math.min(maxSeconds * 1000, uncapped);
  const jitter = Math.floor(random() * Math.min(1000, Math.max(1, delay * 0.2)));
  return delay + jitter;
}
