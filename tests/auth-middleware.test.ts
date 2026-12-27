import express from 'express';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { parseEnv } from '../src/config/env.js';
import { authenticate, requireRole, requireSelf } from '../src/shared/auth/middleware.js';
import { signAccessToken } from '../src/shared/auth/jwt.js';
import { errorHandler } from '../src/shared/errors/error-handler.js';
import { requestIdMiddleware } from '../src/shared/http/request-context.js';
import { VALID_ENV } from './helpers/valid-env.js';

const env = parseEnv(VALID_ENV);
const riderId = '22222222-2222-4222-8222-222222222222';

function createAuthApp() {
  const app = express();
  app.use(requestIdMiddleware);
  app.get('/rider-only', authenticate(env), requireRole('RIDER'), (req, res) => {
    res.status(200).json({ user_id: req.auth?.userId, role: req.auth?.role });
  });
  app.get('/riders/:id', authenticate(env), requireRole('RIDER'), requireSelf('id'), (req, res) => {
    res.status(200).json({ id: req.params.id });
  });
  app.use(errorHandler);
  return app;
}

describe('auth middleware', () => {
  it('returns 401 when the Authorization header is missing', async () => {
    const response = await request(createAuthApp()).get('/rider-only');

    expect(response.status).toBe(401);
    expect(response.body.error.code).toBe('UNAUTHORIZED');
  });

  it('returns 401 for an invalid token', async () => {
    const response = await request(createAuthApp())
      .get('/rider-only')
      .set('Authorization', 'Bearer not-a-jwt');

    expect(response.status).toBe(401);
    expect(response.body.error.code).toBe('UNAUTHORIZED');
    expect(response.body.request_id).toEqual(expect.any(String));
  });

  it('returns 401 for a non-Bearer Authorization scheme', async () => {
    const response = await request(createAuthApp())
      .get('/rider-only')
      .set('Authorization', 'Basic abc');

    expect(response.status).toBe(401);
    expect(response.body.error.code).toBe('UNAUTHORIZED');
  });

  it('returns 403 when the token role is not allowed', async () => {
    const token = await signAccessToken({ userId: riderId, role: 'CUSTOMER' }, env, 3600);
    const response = await request(createAuthApp())
      .get('/rider-only')
      .set('Authorization', `Bearer ${token}`);

    expect(response.status).toBe(403);
    expect(response.body.error.code).toBe('FORBIDDEN');
  });

  it('allows a valid rider token through protected middleware', async () => {
    const token = await signAccessToken({ userId: riderId, role: 'RIDER' }, env, 3600);
    const response = await request(createAuthApp())
      .get('/rider-only')
      .set('Authorization', `Bearer ${token}`);

    expect(response.status).toBe(200);
    expect(response.body).toEqual({ user_id: riderId, role: 'RIDER' });
  });

  it('returns 403 when the path id does not match token sub', async () => {
    const token = await signAccessToken({ userId: riderId, role: 'RIDER' }, env, 3600);
    const response = await request(createAuthApp())
      .get('/riders/33333333-3333-4333-8333-333333333333')
      .set('Authorization', `Bearer ${token}`);

    expect(response.status).toBe(403);
    expect(response.body.error.code).toBe('FORBIDDEN');
  });

  it('allows a rider token when the path id matches token sub', async () => {
    const token = await signAccessToken({ userId: riderId, role: 'RIDER' }, env, 3600);
    const response = await request(createAuthApp())
      .get(`/riders/${riderId}`)
      .set('Authorization', `Bearer ${token}`);

    expect(response.status).toBe(200);
    expect(response.body).toEqual({ id: riderId });
  });

  it('ignores the case of the scheme and of UUIDs', async () => {
    const id = 'abcdefab-cdef-4abc-8def-abcdefabcdef';
    const token = await signAccessToken({ userId: id.toUpperCase(), role: 'RIDER' }, env, 3600);
    const app = createAuthApp();
    const own = await request(app).get('/rider-only').set('Authorization', `bearer ${token}`);
    expect(own.body).toEqual({ user_id: id, role: 'RIDER' });
    for (const path of [id, id.toUpperCase()]) {
      const response = await request(app)
        .get(`/riders/${path}`)
        .set('Authorization', `Bearer ${token}`);
      expect(response.status).toBe(200);
    }
  });
});
