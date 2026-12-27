/** Wait before automatic retry `retry` (1 is the first), or null when no retry is left. */
export function dispatchRetryDelayMs(
  retry: number,
  limits: { seconds: number; maxRetries: number },
  random: () => number = Math.random,
): number | null {
  if (retry > limits.maxRetries) {
    return null;
  }
  // Spreads orders that became ready together. Never shortens the wait.
  const delay = limits.seconds * 1000;
  return delay + Math.floor(random() * Math.min(1000, delay * 0.2));
}
