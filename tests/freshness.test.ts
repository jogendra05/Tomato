import { describe, expect, it } from 'vitest';
import { isRiderLocationFresh } from '../src/modules/riders/freshness.js';

describe('rider location freshness', () => {
  const nowMs = 1_000_000;

  it('treats a ping at exactly 60 seconds as fresh', () => {
    expect(isRiderLocationFresh(nowMs - 60_000, nowMs, 60)).toBe(true);
  });

  it('treats a ping older than 60 seconds as stale', () => {
    expect(isRiderLocationFresh(nowMs - 60_001, nowMs, 60)).toBe(false);
  });

  it('treats a missing or invalid timestamp as stale', () => {
    expect(isRiderLocationFresh(Number.NaN, nowMs, 60)).toBe(false);
  });

  it('treats a ping at the current instant as fresh', () => {
    expect(isRiderLocationFresh(nowMs, nowMs, 60)).toBe(true);
  });

  it('treats a ping 59.999 seconds old as fresh', () => {
    expect(isRiderLocationFresh(nowMs - 59_999, nowMs, 60)).toBe(true);
  });
});
