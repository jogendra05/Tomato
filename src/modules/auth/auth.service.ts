import { Prisma, type PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { signAccessToken } from '../../shared/auth/jwt.js';
import type { AuthRole } from '../../shared/auth/types.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { newAccountData } from './account.js';
import type { LoginRequest, SignupRequest } from './auth.schema.js';
import { DUMMY_PASSWORD_HASH, hashPassword, verifyPassword } from './password.js';

export type UserView = { id: string; email: string | null; role: AuthRole; name: string | null };
export type Session = { token: string; user: UserView };

type Options = { env: Env; prisma: PrismaClient };

async function openSession(env: Env, user: UserView): Promise<Session> {
  const token = await signAccessToken(
    { userId: user.id, role: user.role },
    env,
    env.JWT_TTL_SECONDS,
  );
  return { token, user };
}

function isUniqueViolation(error: unknown): boolean {
  return error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002';
}

export async function signUp(
  { env, prisma }: Options,
  { password, ...account }: SignupRequest,
): Promise<Session> {
  try {
    // Hashing is slow, so it happens before a database connection is taken.
    const passwordHash = await hashPassword(password);
    const { id } = await prisma.user.create({
      data: newAccountData(account, passwordHash),
      select: { id: true },
    });
    const { email, role, name = null } = account;
    return await openSession(env, { id, email, role, name });
  } catch (error: unknown) {
    // The email is the only unique value that a caller chooses.
    if (isUniqueViolation(error)) {
      throw new AppError(409, 'EMAIL_TAKEN', 'An account with this email already exists.');
    }
    rethrowMappedError(error, {
      operation: 'auth.signup',
      unavailableMessage: 'Sign-up is temporarily unavailable.',
    });
  }
}

export async function logIn({ env, prisma }: Options, request: LoginRequest): Promise<Session> {
  try {
    const credential = await prisma.userCredential.findUnique({
      where: { email: request.email },
      include: { user: { select: { role: true, isActive: true } } },
    });
    const matches = await verifyPassword(
      request.password,
      credential?.passwordHash ?? DUMMY_PASSWORD_HASH,
    );
    if (!credential || !matches || !credential.user.isActive) {
      throw new AppError(401, 'INVALID_CREDENTIALS', 'Email or password is wrong.');
    }
    const { userId: id, email, name } = credential;
    return await openSession(env, { id, email, role: credential.user.role, name });
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'auth.login',
      unavailableMessage: 'Login is temporarily unavailable.',
    });
  }
}

export async function readCurrentUser(prisma: PrismaClient, userId: string): Promise<UserView> {
  try {
    const user = await prisma.user.findUnique({
      where: { id: userId },
      select: {
        id: true,
        role: true,
        isActive: true,
        credential: { select: { email: true, name: true } },
      },
    });
    if (!user?.isActive) {
      throw new AppError(401, 'UNAUTHORIZED', 'This account does not exist or is inactive.');
    }
    return {
      id: user.id,
      email: user.credential?.email ?? null,
      role: user.role,
      name: user.credential?.name ?? null,
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'auth.me',
      unavailableMessage: 'Account read is temporarily unavailable.',
    });
  }
}
