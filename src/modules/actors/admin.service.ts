import type { PrismaClient } from '@prisma/client';

export type AdminAccount = { id: string; created: boolean };

/** Creates an admin, or confirms that an existing account is an active admin. */
export async function ensureAdmin(prisma: PrismaClient, userId?: string): Promise<AdminAccount> {
  if (!userId) {
    const created = await prisma.user.create({ data: { role: 'ADMIN' }, select: { id: true } });
    return { id: created.id, created: true };
  }

  const existing = await prisma.user.findUnique({
    where: { id: userId },
    select: { id: true, role: true, isActive: true },
  });
  if (!existing || existing.role !== 'ADMIN' || !existing.isActive) {
    throw new Error('--user-id does not match an active admin account');
  }
  return { id: existing.id, created: false };
}
