import { describe, expect, it } from 'vitest';
import { nextDispatchDelayMs } from '../src/modules/dispatch/backoff.js';

describe('dispatch backoff', () => {
  it('computes bounded exponential retry delay with jitter', () => {
    expect(nextDispatchDelayMs(1, 5, 60, () => 0)).toBe(5000);
    expect(nextDispatchDelayMs(2, 5, 60, () => 0)).toBe(10_000);
    expect(nextDispatchDelayMs(8, 5, 60, () => 0)).toBe(60_000);
    expect(nextDispatchDelayMs(1, 5, 60, () => 0.5)).toBeGreaterThan(5000);
  });
});
