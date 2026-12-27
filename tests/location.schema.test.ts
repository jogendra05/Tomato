import { describe, expect, it } from 'vitest';
import { updateLocationSchema } from '../src/modules/riders/location.schema.js';

describe('location request schema', () => {
  it('accepts a valid ping', () => {
    expect(updateLocationSchema.parse({ lat: 19.076, lng: 72.8777, sequence: 1042 })).toEqual({
      lat: 19.076,
      lng: 72.8777,
      sequence: 1042,
    });
  });

  it('rejects out-of-range coordinates and non-integer sequence', () => {
    expect(() => updateLocationSchema.parse({ lat: 91, lng: 72.8777, sequence: 1 })).toThrow();
    expect(() => updateLocationSchema.parse({ lat: 19.076, lng: 181, sequence: 1 })).toThrow();
    expect(() =>
      updateLocationSchema.parse({ lat: 19.076, lng: 72.8777, sequence: 1.5 }),
    ).toThrow();
  });

  it('accepts Redis GEO latitude bounds, longitude bounds, and sequence zero', () => {
    expect(updateLocationSchema.parse({ lat: -85.05112878, lng: -180, sequence: 0 })).toEqual({
      lat: -85.05112878,
      lng: -180,
      sequence: 0,
    });
    expect(updateLocationSchema.parse({ lat: 85.05112878, lng: 180, sequence: 1 })).toEqual({
      lat: 85.05112878,
      lng: 180,
      sequence: 1,
    });
  });

  it('rejects latitudes outside the Redis GEO range including ±90', () => {
    expect(() => updateLocationSchema.parse({ lat: 90, lng: 72.8777, sequence: 1 })).toThrow();
    expect(() => updateLocationSchema.parse({ lat: -90, lng: 72.8777, sequence: 1 })).toThrow();
    expect(() =>
      updateLocationSchema.parse({ lat: 85.05112879, lng: 72.8777, sequence: 1 }),
    ).toThrow();
    expect(() =>
      updateLocationSchema.parse({ lat: -85.05112879, lng: 72.8777, sequence: 1 }),
    ).toThrow();
  });

  it('needs only a position and ignores unknown fields', () => {
    const position = { lat: 19.076, lng: 72.8777 };
    expect(updateLocationSchema.parse(position)).toEqual(position);
    expect(updateLocationSchema.parse({ ...position, sequence: 1, speed: 20 })).toEqual({
      ...position,
      sequence: 1,
    });
  });

  it('rejects missing coordinates, a bad sequence and numeric strings', () => {
    expect(() => updateLocationSchema.parse({ lat: 19.076, sequence: 1 })).toThrow();
    expect(() => updateLocationSchema.parse({ lng: 72.8777, sequence: 1 })).toThrow();
    expect(() => updateLocationSchema.parse({ lat: 19.076, lng: 72.8777, sequence: -1 })).toThrow();
    expect(() =>
      updateLocationSchema.parse({ lat: 19.076, lng: 72.8777, sequence: '1' }),
    ).toThrow();
    expect(() =>
      updateLocationSchema.parse({ lat: '19.076', lng: 72.8777, sequence: 1 }),
    ).toThrow();
  });
});
