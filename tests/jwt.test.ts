import { SignJWT, decodeJwt, decodeProtectedHeader, jwtVerify } from 'jose';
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

  it('rejects alg none, HS384, HS512, missing exp, and non-UUID subjects', async () => {
    const secret = new TextEncoder().encode(env.JWT_SECRET);
    const now = Math.floor(Date.now() / 1000);
    const basePayload = {
      role: 'RIDER',
      iss: env.JWT_ISSUER,
      aud: env.JWT_AUDIENCE,
      sub: userId,
      iat: now,
      exp: now + 3600,
    };

    const noneHeader = Buffer.from(JSON.stringify({ alg: 'none', typ: 'JWT' })).toString(
      'base64url',
    );
    const nonePayload = Buffer.from(JSON.stringify(basePayload)).toString('base64url');
    await expect(verifyAccessToken(`${noneHeader}.${nonePayload}.`, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });

    const hs256 = await signAccessToken({ userId, role: 'RIDER' }, env, 3600);
    await expect(verifyAccessToken(hs256, env)).resolves.toEqual({ userId, role: 'RIDER' });

    const hs384 = await new SignJWT({ role: 'RIDER' })
      .setProtectedHeader({ alg: 'HS384', typ: 'JWT' })
      .setSubject(userId)
      .setIssuer(env.JWT_ISSUER)
      .setAudience(env.JWT_AUDIENCE)
      .setIssuedAt()
      .setExpirationTime('1h')
      .sign(secret);
    expect(decodeProtectedHeader(hs384).alg).toBe('HS384');
    await expect(jwtVerify(hs384, secret, { algorithms: ['HS384'] })).resolves.toMatchObject({
      payload: { sub: userId },
    });
    await expect(verifyAccessToken(hs384, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });

    const hs512 = await new SignJWT({ role: 'RIDER' })
      .setProtectedHeader({ alg: 'HS512', typ: 'JWT' })
      .setSubject(userId)
      .setIssuer(env.JWT_ISSUER)
      .setAudience(env.JWT_AUDIENCE)
      .setIssuedAt()
      .setExpirationTime('1h')
      .sign(secret);
    expect(decodeProtectedHeader(hs512).alg).toBe('HS512');
    await expect(jwtVerify(hs512, secret, { algorithms: ['HS512'] })).resolves.toMatchObject({
      payload: { sub: userId },
    });
    await expect(verifyAccessToken(hs512, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });

    const missingExp = await new SignJWT({ role: 'RIDER' })
      .setProtectedHeader({ alg: 'HS256', typ: 'JWT' })
      .setSubject(userId)
      .setIssuer(env.JWT_ISSUER)
      .setAudience(env.JWT_AUDIENCE)
      .setIssuedAt()
      .sign(secret);
    await expect(verifyAccessToken(missingExp, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });

    const badSub = await new SignJWT({ role: 'RIDER' })
      .setProtectedHeader({ alg: 'HS256', typ: 'JWT' })
      .setSubject('not-a-uuid')
      .setIssuer(env.JWT_ISSUER)
      .setAudience(env.JWT_AUDIENCE)
      .setIssuedAt()
      .setExpirationTime('1h')
      .sign(secret);
    await expect(verifyAccessToken(badSub, env)).rejects.toMatchObject({
      statusCode: 401,
      code: 'UNAUTHORIZED',
    });
  });
});
