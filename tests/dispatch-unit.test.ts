import { describe, expect, it } from 'vitest';
import { dispatchRetryDelayMs } from '../src/modules/dispatch/backoff.js';

describe('dispatch backoff', () => {
  const delays = [5, 15, 30, 60, 120];

  it('waits 5, 15, 30, 60 and 120 seconds, then gives up', () => {
    const waits = [1, 2, 3, 4, 5, 6].map((retry) => dispatchRetryDelayMs(retry, delays, () => 0));
    expect(waits).toEqual([5000, 15_000, 30_000, 60_000, 120_000, null]);
  });

  it('adds at most one second of jitter and never shortens a wait', () => {
    expect(dispatchRetryDelayMs(1, delays, () => 0.999)).toBeLessThanOrEqual(6000);
    expect(dispatchRetryDelayMs(5, delays, () => 0.999)).toBeLessThanOrEqual(121_000);
    expect(dispatchRetryDelayMs(1, delays, () => 0.5)).toBeGreaterThan(5000);
  });
});
