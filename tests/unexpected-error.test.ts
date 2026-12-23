import type { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { VALID_ENV } from './helpers/valid-env.js';

describe('unexpected error responses', () => {
  it('returns 500 INTERNAL_ERROR without internals when menu lookup throws a programming error', async () => {
    const prisma = {
      restaurant: {
        findUnique: async () => {
          throw new Error('simulated programming failure');
        },
      },
    } as unknown as PrismaClient;
    const env = parseEnv(VALID_ENV);
    const app = createApp({ env, prisma });

    const response = await request(app).get(
      '/api/restaurants/aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa/menu',
    );

    expect(response.status).toBe(500);
    expect(response.body.error.code).toBe('INTERNAL_ERROR');
    const serialized = JSON.stringify(response.body);
    expect(serialized).not.toMatch(/simulated programming failure/);
    expect(serialized).not.toMatch(/stack/i);
    expect(serialized).not.toMatch(/prisma/i);
    expect(serialized).not.toMatch(/SELECT /i);
  });
});
