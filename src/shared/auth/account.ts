import type { PrismaClient } from '@prisma/client';
import { AppError } from '../errors/app-error.js';
import type { AuthPrincipal } from './types.js';

/**
 * JWTs stay valid until they expire, so writes re-check that the account still exists, is active
 * and still has the role in the token.
 */
export async function assertActiveAccount(
  prisma: PrismaClient,
  actor: AuthPrincipal,
): Promise<void> {
  const user = await prisma.user.findUnique({
    where: { id: actor.userId },
    select: { isActive: true, role: true },
  });
  if (!user || !user.isActive || user.role !== actor.role) {
    throw new AppError(403, 'FORBIDDEN', 'This account is not allowed to perform this action.');
  }
}
