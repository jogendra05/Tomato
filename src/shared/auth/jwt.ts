import { SignJWT, jwtVerify } from 'jose';
import type { Env } from '../../config/env.js';
import { AppError } from '../errors/app-error.js';
import { isAuthRole, type AuthPrincipal, type AuthRole } from './types.js';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

export type JwtConfig = Pick<Env, 'JWT_SECRET' | 'JWT_ISSUER' | 'JWT_AUDIENCE'>;

function secretKey(secret: string): Uint8Array {
  return new TextEncoder().encode(secret);
}

export async function signAccessToken(
  principal: AuthPrincipal,
  config: JwtConfig,
  ttlSeconds: number,
): Promise<string> {
  return await new SignJWT({ role: principal.role })
    .setProtectedHeader({ alg: 'HS256', typ: 'JWT' })
    .setSubject(principal.userId)
    .setIssuer(config.JWT_ISSUER)
    .setAudience(config.JWT_AUDIENCE)
    .setIssuedAt()
    .setExpirationTime(`${ttlSeconds}s`)
    .sign(secretKey(config.JWT_SECRET));
}

export async function verifyAccessToken(token: string, config: JwtConfig): Promise<AuthPrincipal> {
  return (await verifyTokenWithExpiry(token, config)).principal;
}

export async function verifyTokenWithExpiry(
  token: string,
  config: JwtConfig,
): Promise<{ principal: AuthPrincipal; expiresAtMs: number }> {
  try {
    const { payload } = await jwtVerify(token, secretKey(config.JWT_SECRET), {
      issuer: config.JWT_ISSUER,
      audience: config.JWT_AUDIENCE,
      algorithms: ['HS256'],
      requiredClaims: ['exp', 'sub'],
    });

    if (
      typeof payload.sub !== 'string' ||
      !UUID_PATTERN.test(payload.sub) ||
      !isAuthRole(payload.role) ||
      typeof payload.exp !== 'number'
    ) {
      throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is invalid.');
    }

    return {
      principal: { userId: payload.sub.toLowerCase(), role: payload.role },
      expiresAtMs: payload.exp * 1000,
    };
  } catch (error: unknown) {
    if (error instanceof AppError) {
      throw error;
    }
    throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is invalid.');
  }
}

export function readBearerToken(headerValue: string | undefined): string {
  if (!headerValue) {
    throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.');
  }

  const [scheme, token, extra] = headerValue.split(' ');
  if (scheme?.toLowerCase() !== 'bearer' || !token || extra) {
    throw new AppError(401, 'UNAUTHORIZED', 'Authentication token is invalid.');
  }

  return token;
}

export type { AuthRole };
