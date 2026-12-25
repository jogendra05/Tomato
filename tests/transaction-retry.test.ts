import { Prisma } from '@prisma/client';
import { describe, expect, it, vi } from 'vitest';
import { withTransactionRetry } from '../src/shared/database/transaction-retry.js';
import { AppError } from '../src/shared/errors/app-error.js';
import { rethrowMappedError } from '../src/shared/errors/map-error.js';

const known = (code: string, meta?: Record<string, unknown>) =>
  new Prisma.PrismaClientKnownRequestError('failed', { code, clientVersion: 'test', meta });
const deadlock = known('P2010', { code: '40P01' });

/** G2-18: only a transaction PostgreSQL rolled back may run again. */
describe('withTransactionRetry', () => {
  it.each([
    ['a deadlock in a raw query', deadlock],
    ['a serialization failure', known('P2010', { code: '40001' })],
    ['a write conflict reported by Prisma', known('P2034')],
    [
      'a deadlock in a model query',
      new Prisma.PrismaClientUnknownRequestError('PostgresError { code: "40P01", message: "x" }', {
        clientVersion: 'test',
      }),
    ],
  ])('repeats after %s and returns the later result', async (_name, error) => {
    const run = vi.fn().mockRejectedValueOnce(error).mockRejectedValueOnce(error);
    run.mockResolvedValueOnce('done');
    expect(await withTransactionRetry('test', run)).toBe('done');
    expect(run).toHaveBeenCalledTimes(3);
  });

  it('gives up after three attempts, which the API answers with 503', async () => {
    const run = vi.fn().mockRejectedValue(deadlock);
    const failure = await withTransactionRetry('test', run).catch((error: unknown) => error);
    expect(failure).toBe(deadlock);
    expect(run).toHaveBeenCalledTimes(3);
    expect(() =>
      rethrowMappedError(failure, { operation: 'test', unavailableMessage: 'later' }),
    ).toThrowError(expect.objectContaining({ statusCode: 503, code: 'DEPENDENCY_UNAVAILABLE' }));
  });

  it.each([
    ['a lost connection, whose commit may have happened', known('P1017')],
    ['a unique violation', known('P2002')],
    ['another SQL error', known('P2010', { code: '23514' })],
    ['a business refusal', new AppError(409, 'OFFER_NOT_AVAILABLE', 'no')],
  ])('does not repeat after %s', async (_name, error) => {
    const run = vi.fn().mockRejectedValue(error);
    await expect(withTransactionRetry('test', run)).rejects.toBe(error);
    expect(run).toHaveBeenCalledTimes(1);
  });
});
