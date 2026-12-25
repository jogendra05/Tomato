import type { UserRole } from '@prisma/client';

export const USER_ROLES = ['CUSTOMER', 'RESTAURANT', 'RIDER', 'ADMIN'] as const;

export type AuthRole = (typeof USER_ROLES)[number];

export type AuthPrincipal = {
  userId: string;
  role: AuthRole;
};

export function isAuthRole(value: unknown): value is AuthRole {
  return typeof value === 'string' && (USER_ROLES as readonly string[]).includes(value);
}

export function toAuthRole(role: UserRole): AuthRole {
  return role;
}

declare module 'express-serve-static-core' {
  interface Request {
    auth?: AuthPrincipal;
    /** When the token of `auth` expires. A response that stays open must end by then. */
    authExpiresAtMs?: number;
  }
}
