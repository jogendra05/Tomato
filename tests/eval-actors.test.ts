import type { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { VALID_ENV } from './helpers/valid-env.js';

const unusedPrisma = {
  $transaction: async () => {
    throw new Error('database should not be called');
  },
} as unknown as PrismaClient;

const validBody = {
  riders: 1,
  restaurants: 1,
  customers: 1,
  near: { lat: 19.076, lng: 72.8777 },
  rider_capacity: 2,
};

describe('POST /api/eval/actors', () => {
  it('returns 404 EVAL_HOOK_DISABLED when the hook is disabled', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'false' });
    const app = createApp({ env, prisma: unusedPrisma });

    const response = await request(app).post('/api/eval/actors').send(validBody);

    expect(response.status).toBe(404);
    expect(response.body.error.code).toBe('EVAL_HOOK_DISABLED');
  });

  it('returns 404 EVAL_HOOK_DISABLED by default and before request validation', async () => {
    const env = parseEnv(VALID_ENV);
    const app = createApp({ env, prisma: unusedPrisma });

    expect(env.EVAL_ACTORS_ENABLED).toBe(false);

    const response = await request(app).post('/api/eval/actors').send({});

    expect(response.status).toBe(404);
    expect(response.body.error.code).toBe('EVAL_HOOK_DISABLED');
  });

  it('returns 422 when required fields are missing', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' });
    const app = createApp({ env, prisma: unusedPrisma });

    const response = await request(app).post('/api/eval/actors').send({
      riders: 1,
      restaurants: 1,
      customers: 1,
    });

    expect(response.status).toBe(422);
    expect(response.body.error.code).toBe('VALIDATION_ERROR');
  });

  it('returns 422 when any single required field is omitted', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' });
    const app = createApp({ env, prisma: unusedPrisma });
    const requiredFields = [
      'riders',
      'restaurants',
      'customers',
      'near',
      'rider_capacity',
    ] as const;

    for (const field of requiredFields) {
      const body: Record<string, unknown> = { ...validBody };
      delete body[field];
      const response = await request(app).post('/api/eval/actors').send(body);
      expect(response.status).toBe(422);
      expect(response.body.error.code).toBe('VALIDATION_ERROR');
    }
  });

  it('returns 422 for negative counts, zero capacity, and out-of-range coordinates', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' });
    const app = createApp({ env, prisma: unusedPrisma });

    const negative = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, riders: -1 });
    const zeroCapacity = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, rider_capacity: 0 });
    const badLat = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, near: { lat: 99, lng: 72.8777 } });

    expect(negative.status).toBe(422);
    expect(zeroCapacity.status).toBe(422);
    expect(badLat.status).toBe(422);
  });

  it('returns 422 for negative capacity, invalid longitude, non-integer counts, and numeric strings', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' });
    const app = createApp({ env, prisma: unusedPrisma });

    const negativeCapacity = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, rider_capacity: -2 });
    const badLng = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, near: { lat: 19.076, lng: 181 } });
    const fractionalCount = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, customers: 1.5 });
    const stringCount = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, riders: '1' });

    expect(negativeCapacity.status).toBe(422);
    expect(badLng.status).toBe(422);
    expect(fractionalCount.status).toBe(422);
    expect(stringCount.status).toBe(422);
  });

  it('returns 422 when a count exceeds EVAL_MAX_ACTORS_PER_REQUEST', async () => {
    const env = parseEnv({
      ...VALID_ENV,
      EVAL_ACTORS_ENABLED: 'true',
      EVAL_MAX_ACTORS_PER_REQUEST: '2',
    });
    const app = createApp({ env, prisma: unusedPrisma });

    const response = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, riders: 3 });

    expect(response.status).toBe(422);
    expect(response.body.error.code).toBe('VALIDATION_ERROR');
  });

  it('returns 422 for unknown request fields and does not invent defaults', async () => {
    const env = parseEnv({ ...VALID_ENV, EVAL_ACTORS_ENABLED: 'true' });
    const app = createApp({ env, prisma: unusedPrisma });

    const extra = await request(app)
      .post('/api/eval/actors')
      .send({ ...validBody, extra: true });
    const missingCapacity = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
      });

    expect(extra.status).toBe(422);
    expect(missingCapacity.status).toBe(422);
  });
});
