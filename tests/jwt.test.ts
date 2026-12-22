import { decodeJwt } from 'jose';
import { describe, expect, it } from 'vitest';
import { parseEnv } from '../src/config/env.js';
import { signAccessToken, verifyAccessToken } from '../src/shared/auth/jwt.js';
import { VALID_ENV } from './helpers/valid-env.js';

const env = parseEnv(VALID_ENV);
const userId = '11111111-1111-4111-8111-111111111111';

describe('JWT', () => {
  it('issues a token whose subject and role round-trip', async () => {
    const token = await signAccessToken({ userId, role: 'RIDER' }, env, 3600);
    const principal = await verifyAccessToken(token, env);

    expect(principal).toEqual({ userId, role: 'RIDER' });
  });

  it('includes sub, role, iss, aud, and expiry claims', async () => {
    const token = await signAccessToken({ userId, role: 'CUSTOMER' }, env, 3600);
    const payload = decodeJwt(token);

    expect(payload.sub).toBe(userId);
    expect(payload.role).toBe('CUSTOMER');
    expect(payload.iss).toBe(env.JWT_ISSUER);
    expect(payload.aud).toBe(env.JWT_AUDIENCE);
    expect(typeof payload.exp).toBe('number');
    expect(typeof payload.iat).toBe('number');
    expect((payload.exp ?? 0) - (payload.iat ?? 0)).toBe(3600);
  });

  it('rejects a token with the wrong issuer', async () => {
    const token = await signAccessToken({ userId, role: 'RIDER' }, env, 3600);

    await expect(
      verifyAccessToken(token, { ...env, JWT_ISSUER: 'other-issuer' }),
    ).rejects.toMatchObject({ statusCode: 401, code: 'UNAUTHORIZED' });
  });

  it('rejects a token with the wrong audience', async () => {
    const token = await signAccessToken({ userId, role: 'RIDER' }, env, 3600);

    await expect(
      verifyAccessToken(token, { ...env, JWT_AUDIENCE: 'other-audience' }),
    ).rejects.toMatchObject({ statusCode: 401, code: 'UNAUTHORIZED' });
  });

  it('rejects a token signed with a different secret', async () => {
    const token = await signAccessToken({ userId, role: 'CUSTOMER' }, env, 3600);

    await expect(
      verifyAccessToken(token, { ...env, JWT_SECRET: 'another-jwt-secret' }),
    ).rejects.toMatchObject({ statusCode: 401, code: 'UNAUTHORIZED' });
  });

  it('rejects an expired token', async () => {
    const token = await signAccessToken({ userId, role: 'RESTAURANT' }, env, -10);

    await expect(verifyAccessToken(token, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });
  });
});
