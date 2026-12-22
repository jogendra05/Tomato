import { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { afterAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { VALID_ENV } from './helpers/valid-env.js';

const unreachableDbUrl = 'postgres://user:pass@127.0.0.1:1/tomato';
const restaurantId = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
const customerId = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
const orderId = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc';
const menuItemId = 'dddddddd-dddd-4ddd-8ddd-dddddddddddd';

describe('Postgres unavailable mapping', () => {
  const prisma = new PrismaClient({
    datasources: { db: { url: unreachableDbUrl } },
  });
  const env = parseEnv({
    ...VALID_ENV,
    DATABASE_URL: unreachableDbUrl,
    DIRECT_URL: unreachableDbUrl,
  });
  const app = createApp({ env, prisma });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  it('returns 503 DEPENDENCY_UNAVAILABLE for menu read when Postgres is down', async () => {
    const response = await request(app).get(`/api/restaurants/${restaurantId}/menu`);

    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
    expect(response.body.request_id).toEqual(expect.any(String));
  });

  it('returns 503 DEPENDENCY_UNAVAILABLE for order create when Postgres is down', async () => {
    const token = await signAccessToken({ userId: customerId, role: 'CUSTOMER' }, env, 3600);
    const response = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'db-down-create')
      .send({
        restaurant_id: restaurantId,
        items: [{ menu_item_id: menuItemId, quantity: 1 }],
        delivery_address: { line1: 'Example Road, Mumbai', lat: 19.076, lng: 72.8777 },
      });

    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
  });

  it('returns 503 DEPENDENCY_UNAVAILABLE for order read when Postgres is down', async () => {
    const token = await signAccessToken({ userId: customerId, role: 'CUSTOMER' }, env, 3600);
    const response = await request(app)
      .get(`/api/orders/${orderId}`)
      .set('Authorization', `Bearer ${token}`);

    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
  });
});
