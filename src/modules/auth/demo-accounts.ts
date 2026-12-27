import type { Prisma, PrismaClient } from '@prisma/client';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { newAccountData, type NewAccount } from './account.js';
import { hashPassword } from './password.js';

export const DEMO_PASSWORD = 'tomato123';

const DEMO_ACCOUNTS: NewAccount[] = [
  { role: 'ADMIN', email: 'admin@tomato.test', name: 'Demo Admin' },
  { role: 'CUSTOMER', email: 'customer@tomato.test', name: 'Demo Customer' },
  {
    role: 'RESTAURANT',
    email: 'restaurant@tomato.test',
    name: 'Demo Restaurant',
    lat: 19.076,
    lng: 72.8777,
  },
  { role: 'RIDER', email: 'rider@tomato.test', name: 'Demo Rider', capacity: 2 },
];

export type DemoAccount = { email: string; role: string; id: string; created: boolean };

async function resetAccount(
  tx: Prisma.TransactionClient,
  userId: string,
  account: NewAccount,
  passwordHash: string,
): Promise<void> {
  await tx.user.update({
    where: { id: userId },
    data: {
      isActive: true,
      credential: { update: { passwordHash, name: account.name } },
      ...(account.role === 'RESTAURANT' && {
        restaurant: {
          update: { name: account.name, lat: account.lat, lng: account.lng, isActive: true },
        },
      }),
      ...(account.role === 'RIDER' && {
        rider: { update: { capacity: account.capacity, isActive: true } },
      }),
    },
  });
}

/** Creates the demo accounts, or resets them if they exist. Their orders are kept. */
export async function seedDemoAccounts(prisma: PrismaClient): Promise<DemoAccount[]> {
  const hashes = await Promise.all(DEMO_ACCOUNTS.map(() => hashPassword(DEMO_PASSWORD)));
  return await prisma.$transaction(async (tx) => {
    const seeded: DemoAccount[] = [];
    for (const [index, account] of DEMO_ACCOUNTS.entries()) {
      const { email, role } = account;
      const passwordHash = hashes[index]!;
      const existing = await tx.userCredential.findUnique({
        where: { email },
        select: { userId: true, user: { select: { role: true } } },
      });
      if (existing?.user.role === role) {
        await resetAccount(tx, existing.userId, account, passwordHash);
        seeded.push({ email, role, id: existing.userId, created: false });
        continue;
      }
      if (existing) {
        // Somebody signed up with this email in another role. That account loses its login.
        await tx.userCredential.delete({ where: { email } });
      }
      const { id } = await tx.user.create({
        data: newAccountData(account, passwordHash),
        select: { id: true },
      });
      seeded.push({ email, role, id, created: true });
    }
    return seeded;
  }, INTERACTIVE_TRANSACTION_OPTIONS);
}
