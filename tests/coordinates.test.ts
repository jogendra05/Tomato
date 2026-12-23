import { describe, expect, it } from 'vitest';
import { restaurantCoordinate } from '../src/modules/actors/eval-actors.service.js';
import { REDIS_GEO_MAX_LATITUDE, REDIS_GEO_MIN_LATITUDE } from '../src/shared/geo/coordinates.js';

describe('evaluator restaurant coordinates', () => {
  it('keeps typical near placement close to the supplied point', () => {
    const first = restaurantCoordinate({ lat: 19.076, lng: 72.8777 }, 0);
    const second = restaurantCoordinate({ lat: 19.076, lng: 72.8777 }, 1);

    expect(first).toEqual({ lat: 19.076, lng: 72.8777 });
    expect(second.lat).toBeCloseTo(19.077);
    expect(second.lng).toBeCloseTo(72.8787);
    expect(second).not.toEqual(first);
  });

  it('normalizes generated coordinates at geographic extremes into Redis GEO bounds', () => {
    const generated = Array.from({ length: 20 }, (_, index) =>
      restaurantCoordinate({ lat: 90, lng: 180 }, index),
    );

    for (const coordinate of generated) {
      expect(coordinate.lat).toBeGreaterThanOrEqual(REDIS_GEO_MIN_LATITUDE);
      expect(coordinate.lat).toBeLessThanOrEqual(REDIS_GEO_MAX_LATITUDE);
      expect(coordinate.lng).toBeGreaterThanOrEqual(-180);
      expect(coordinate.lng).toBeLessThanOrEqual(180);
    }

    const unique = new Set(generated.map((coordinate) => `${coordinate.lat},${coordinate.lng}`));
    expect(unique.size).toBeGreaterThan(1);
  });
});
