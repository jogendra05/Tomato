import type { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { restaurantCoordinate } from '../src/modules/actors/eval-actors.service.js';
import { haversineDistanceKm } from '../src/modules/tracking/eta.js';
import {
  MAX_LONGITUDE,
  MIN_LONGITUDE,
  REDIS_GEO_MAX_LATITUDE,
  REDIS_GEO_MIN_LATITUDE,
} from '../src/shared/geo/coordinates.js';
import { VALID_ENV } from './helpers/valid-env.js';

const MAX_DISTANCE_KM = 2;
const POSTGRES_INT4_MAX = 2_147_483_647;

/** G1-09: riders placed at `near` must be able to serve every generated restaurant. */
describe('evaluator restaurant placement', () => {
  it.each([
    ['Mumbai', { lat: 19.076, lng: 72.8777 }],
    ['the equator', { lat: 0, lng: 0 }],
    ['the antimeridian, east side', { lat: 10, lng: 180 }],
    ['the antimeridian, west side', { lat: -10, lng: -179.9999 }],
    ['the northern GEO limit', { lat: REDIS_GEO_MAX_LATITUDE, lng: 25 }],
    ['the southern GEO limit', { lat: REDIS_GEO_MIN_LATITUDE, lng: -25 }],
    ['the north pole', { lat: 90, lng: 100 }],
    ['the south pole', { lat: -90, lng: -100 }],
  ])('places 500 distinct restaurants within 2 km at %s', (_name, near) => {
    const origin = {
      lat: Math.min(REDIS_GEO_MAX_LATITUDE, Math.max(REDIS_GEO_MIN_LATITUDE, near.lat)),
      lng: near.lng,
    };
    const points = Array.from({ length: 500 }, (_, index) => restaurantCoordinate(near, index));
    for (const point of points) {
      expect(haversineDistanceKm(origin, point)).toBeLessThanOrEqual(MAX_DISTANCE_KM * 1.01);
      expect(point.lat).toBeGreaterThanOrEqual(REDIS_GEO_MIN_LATITUDE);
      expect(point.lat).toBeLessThanOrEqual(REDIS_GEO_MAX_LATITUDE);
      expect(point.lng).toBeGreaterThanOrEqual(MIN_LONGITUDE);
      expect(point.lng).toBeLessThanOrEqual(MAX_LONGITUDE);
    }
    const distinct = new Set(
      points.map((point) => `${point.lat.toFixed(6)},${point.lng.toFixed(6)}`),
    );
    expect(distinct.size).toBe(500);
    expect(haversineDistanceKm(origin, points[0]!)).toBeLessThan(0.001);
  });

  it('stays within 2 km when the configured maximum exceeds 500', () => {
    const near = { lat: 19.076, lng: 72.8777 };
    for (const index of [501, 1000, 5000]) {
      const distance = haversineDistanceKm(near, restaurantCoordinate(near, index));
      expect(distance).toBeLessThanOrEqual(MAX_DISTANCE_KM * 1.01);
    }
  });

  it('bounds rider_capacity with a message about that field', async () => {
    const capacities: unknown[] = [];
    const prisma = {
      $transaction: async (work: (tx: unknown) => Promise<unknown>) => {
        const createMany = async ({ data }: { data: Array<{ capacity?: number }> }) => {
          capacities.push(...data.flatMap((row) => row.capacity ?? []));
          return { count: data.length };
        };
        const table = { createMany };
        return await work({
          user: table,
          customer: table,
          restaurant: table,
          rider: table,
          menuItem: table,
        });
      },
    } as unknown as PrismaClient;
    const app = createApp({ env: parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' }), prisma });
    const send = (rider_capacity: unknown) =>
      request(app)
        .post('/api/eval/actors')
        .send({
          riders: 1,
          restaurants: 0,
          customers: 0,
          near: { lat: 1, lng: 1 },
          rider_capacity,
        });

    for (const invalid of [POSTGRES_INT4_MAX + 1, 1e300, 0, 1.5]) {
      const response = await send(invalid);
      expect([response.status, response.body.error.code]).toEqual([422, 'VALIDATION_ERROR']);
      expect(JSON.stringify(response.body.error.details)).toContain('rider_capacity');
      expect(JSON.stringify(response.body)).not.toContain('Order total');
    }
    expect(capacities).toEqual([]);
    expect((await send(POSTGRES_INT4_MAX)).status).toBe(200);
    expect(capacities).toEqual([POSTGRES_INT4_MAX]);
  });
});
