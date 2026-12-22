import { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { verifyAccessToken } from '../src/shared/auth/jwt.js';
import { authenticate, requireRole } from '../src/shared/auth/middleware.js';
import { errorHandler } from '../src/shared/errors/error-handler.js';
import { requestIdMiddleware } from '../src/shared/http/request-context.js';
import { VALID_ENV } from './helpers/valid-env.js';
import express from 'express';

const databaseUrl = process.env.TOMATO_TEST_DATABASE_URL;
const describeIntegration = databaseUrl ? describe : describe.skip;

describeIntegration('POST /api/eval/actors integration', () => {
  let prisma: PrismaClient;

  beforeAll(async () => {
    prisma = new PrismaClient({
      datasources: { db: { url: databaseUrl } },
    });
    await prisma.$connect();
  });

  afterAll(async () => {
    await prisma.$disconnect();
  });

  it('creates actors with exact response keys, seeded menus, and usable tokens', async () => {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      EVAL_ACTORS_ENABLED: 'true',
    });
    const app = createApp({ env, prisma });

    const response = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 3,
      });

    expect(response.status).toBe(200);
    expect(Object.keys(response.body).sort()).toEqual(['customers', 'restaurants', 'riders']);
    expect(response.body.riders).toHaveLength(1);
    expect(response.body.restaurants).toHaveLength(1);
    expect(response.body.customers).toHaveLength(1);
    expect(Object.keys(response.body.riders[0]).sort()).toEqual(['capacity', 'id', 'token']);
    expect(Object.keys(response.body.restaurants[0]).sort()).toEqual(['id', 'token']);
    expect(Object.keys(response.body.customers[0]).sort()).toEqual(['id', 'token']);
    expect(response.body.riders[0].capacity).toBe(3);

    const riderPrincipal = await verifyAccessToken(response.body.riders[0].token, env);
    expect(riderPrincipal.userId).toBe(response.body.riders[0].id);
    expect(riderPrincipal.role).toBe('RIDER');

    const restaurantId = response.body.restaurants[0].id as string;
    const menu = await prisma.menuItem.findMany({
      where: { restaurantId },
      orderBy: { pricePaise: 'desc' },
    });
    expect(menu.map((item) => ({ name: item.name, pricePaise: item.pricePaise }))).toEqual([
      { name: 'Demo Veg Meal', pricePaise: 19900 },
      { name: 'Demo Snack', pricePaise: 9900 },
    ]);

    const persistedRider = await prisma.rider.findUnique({
      where: { userId: response.body.riders[0].id as string },
    });
    expect(persistedRider?.capacity).toBe(3);

    const restaurantPrincipal = await verifyAccessToken(response.body.restaurants[0].token, env);
    expect(restaurantPrincipal.userId).toBe(response.body.restaurants[0].id);
    expect(restaurantPrincipal.role).toBe('RESTAURANT');

    const customerPrincipal = await verifyAccessToken(response.body.customers[0].token, env);
    expect(customerPrincipal.userId).toBe(response.body.customers[0].id);
    expect(customerPrincipal.role).toBe('CUSTOMER');

    const authApp = express();
    authApp.use(requestIdMiddleware);
    authApp.get('/protected', authenticate(env), requireRole('RIDER'), (req, res) => {
      res.status(200).json({ sub: req.auth?.userId });
    });
    authApp.get('/restaurant-only', authenticate(env), requireRole('RESTAURANT'), (req, res) => {
      res.status(200).json({ sub: req.auth?.userId, role: req.auth?.role });
    });
    authApp.get('/customer-only', authenticate(env), requireRole('CUSTOMER'), (req, res) => {
      res.status(200).json({ sub: req.auth?.userId, role: req.auth?.role });
    });
    authApp.use(errorHandler);

    const protectedResponse = await request(authApp)
      .get('/protected')
      .set('Authorization', `Bearer ${response.body.riders[0].token}`);
    expect(protectedResponse.status).toBe(200);
    expect(protectedResponse.body.sub).toBe(response.body.riders[0].id);

    const restaurantProtected = await request(authApp)
      .get('/restaurant-only')
      .set('Authorization', `Bearer ${response.body.restaurants[0].token}`);
    expect(restaurantProtected.status).toBe(200);
    expect(restaurantProtected.body).toEqual({
      sub: response.body.restaurants[0].id,
      role: 'RESTAURANT',
    });

    const customerProtected = await request(authApp)
      .get('/customer-only')
      .set('Authorization', `Bearer ${response.body.customers[0].token}`);
    expect(customerProtected.status).toBe(200);
    expect(customerProtected.body).toEqual({
      sub: response.body.customers[0].id,
      role: 'CUSTOMER',
    });

    const wrongRole = await request(authApp)
      .get('/protected')
      .set('Authorization', `Bearer ${response.body.customers[0].token}`);
    expect(wrongRole.status).toBe(403);
    expect(wrongRole.body.error.code).toBe('FORBIDDEN');
  });

  it('returns empty arrays when counts are zero', async () => {
    const env = parseEnv({
      ...VALID_ENV,
      DATABASE_URL: databaseUrl,
      DIRECT_URL: databaseUrl,
      EVAL_ACTORS_ENABLED: 'true',
    });
    const app = createApp({ env, prisma });

    const response = await request(app)
      .post('/api/eval/actors')
      .send({
        riders: 0,
        restaurants: 0,
        customers: 0,
        near: { lat: 19.076, lng: 72.8777 },
        rider_capacity: 2,
      });

    expect(response.status).toBe(200);
    expect(response.body).toEqual({
      riders: [],
      restaurants: [],
      customers: [],
    });
  });
});
