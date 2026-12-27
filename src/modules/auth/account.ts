import type { Prisma } from '@prisma/client';
import { DEMO_MENU_ITEMS } from '../actors/demo-menu.js';
import type { SignupRequest } from './auth.schema.js';

type WithoutPassword<T> = T extends unknown ? Omit<T, 'password'> : never;

export type NewAccount =
  WithoutPassword<SignupRequest> | { role: 'ADMIN'; email: string; name?: string };

function profileOf(account: NewAccount): Partial<Prisma.UserCreateInput> {
  switch (account.role) {
    case 'CUSTOMER':
      return { customer: { create: { displayName: account.name } } };
    case 'RESTAURANT':
      return {
        restaurant: {
          create: {
            name: account.name ?? 'Restaurant',
            lat: account.lat,
            lng: account.lng,
            menuItems: { create: DEMO_MENU_ITEMS.map((item) => ({ ...item })) },
          },
        },
      };
    case 'RIDER':
      return { rider: { create: { capacity: account.capacity } } };
    case 'ADMIN':
      return {};
  }
}

/** For one `user.create`, which Prisma runs as one transaction with everything nested in it. */
export function newAccountData(account: NewAccount, passwordHash: string): Prisma.UserCreateInput {
  return {
    role: account.role,
    credential: { create: { email: account.email, name: account.name, passwordHash } },
    ...profileOf(account),
  };
}
