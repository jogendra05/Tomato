import { describe, expect, it } from 'vitest';
import { dispatchRetryDelayMs } from '../src/modules/dispatch/backoff.js';

describe('dispatch retry wait', () => {
  const limits = { seconds: 5, maxRetries: 180 };

  it('waits the same time before every retry, then gives up', () => {
    const waits = [1, 2, 100, 180, 181].map((retry) =>
      dispatchRetryDelayMs(retry, limits, () => 0),
    );
    expect(waits).toEqual([5000, 5000, 5000, 5000, null]);
  });

  it('adds at most one second of jitter and never shortens a wait', () => {
    expect(dispatchRetryDelayMs(1, limits, () => 0.999)).toBeLessThanOrEqual(6000);
    expect(dispatchRetryDelayMs(1, { ...limits, seconds: 60 }, () => 0.999)).toBeLessThanOrEqual(
      61_000,
    );
    expect(dispatchRetryDelayMs(1, limits, () => 0.5)).toBeGreaterThan(5000);
  });
});
