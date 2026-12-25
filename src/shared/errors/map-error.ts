import { Prisma } from '@prisma/client';
import { ZodError } from 'zod';
import { getCurrentRequestId } from '../http/request-context.js';
import { getLogger } from '../observability/logger.js';
import { AppError } from './app-error.js';

const PRISMA_UNAVAILABLE_CODES = new Set([
  'P1000',
  'P1001',
  'P1002',
  'P1008',
  'P1017',
  'P2024',
  'P2028',
]);

/** SQLSTATE class 08 (connection), 57P0x (server shutdown or restart) and 53300 (too many clients). */
const UNAVAILABLE_SQLSTATE = /^(08[0-9A-Z]{3}|57P0[1-5]|53300)$/;

/** PostgreSQL rolled the transaction back: serialization failure or deadlock victim. */
const RETRYABLE_TRANSACTION_SQLSTATE = new Set(['40001', '40P01']);

const NETWORK_ERROR_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ENOTFOUND',
  'ETIMEDOUT',
  'EAI_AGAIN',
  'EPIPE',
]);

export type ErrorMapOptions = {
  operation: string;
  unavailableMessage: string;
};

function readErrorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) {
    return undefined;
  }
  const code = (error as { code?: unknown }).code;
  return typeof code === 'string' ? code : undefined;
}

function readErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : '';
}

function isNetworkFailure(error: unknown): boolean {
  const code = readErrorCode(error);
  if (code && NETWORK_ERROR_CODES.has(code)) {
    return true;
  }
  const message = readErrorMessage(error);
  return /ECONNREFUSED|ECONNRESET|ENOTFOUND|ETIMEDOUT|EAI_AGAIN/i.test(message);
}

/** Prisma reports a failed raw query as P2010 and keeps the PostgreSQL code in `meta`. */
function readSqlState(error: unknown): string | undefined {
  if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2010') {
    const code = error.meta?.code;
    return typeof code === 'string' ? code : undefined;
  }
  // Model queries that lose their connection surface only as text from the query engine.
  if (error instanceof Prisma.PrismaClientUnknownRequestError) {
    return /PostgresError \{ code: "([0-9A-Z]{5})"/.exec(error.message)?.[1];
  }
  return undefined;
}

/** True only when the whole transaction was rolled back, so running it again is safe. */
export function isRetryableTransactionError(error: unknown): boolean {
  const sqlState = readSqlState(error);
  if (sqlState !== undefined) {
    return RETRYABLE_TRANSACTION_SQLSTATE.has(sqlState);
  }
  return error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2034';
}

export function isDependencyUnavailable(error: unknown): boolean {
  if (error instanceof Prisma.PrismaClientInitializationError) {
    return true;
  }

  const sqlState = readSqlState(error);
  if (sqlState !== undefined) {
    return UNAVAILABLE_SQLSTATE.test(sqlState);
  }

  if (error instanceof Prisma.PrismaClientKnownRequestError) {
    return PRISMA_UNAVAILABLE_CODES.has(error.code);
  }

  if (error instanceof Error && error.name === 'MaxRetriesPerRequestError') {
    return true;
  }

  if (isNetworkFailure(error)) {
    return true;
  }

  const message = readErrorMessage(error);
  return (
    /can't reach database server/i.test(message) ||
    /connection.*(closed|terminated|timed out|timeout)/i.test(message) ||
    /redis.*(closed|unavailable|timed out|timeout)/i.test(message) ||
    /^command timed out$/i.test(message) ||
    /stream isn't writeable/i.test(message) ||
    /connect etimedout/i.test(message) ||
    /Redis did not become ready/i.test(message) ||
    /Redis connection ended/i.test(message)
  );
}

function isInvalidRedisCoordinate(error: unknown): boolean {
  return /invalid longitude,latitude pair/i.test(readErrorMessage(error));
}

function isIntegerOverflow(error: unknown): boolean {
  const message = readErrorMessage(error);
  return (
    /Unable to fit integer value/i.test(message) ||
    /INT4 \(32-bit signed integer\)/i.test(message) ||
    /integer out of range/i.test(message)
  );
}

function logMappedFailure(error: unknown, options: ErrorMapOptions, statusCode: number): void {
  const logger = getLogger();
  const payload = {
    err: error,
    request_id: getCurrentRequestId(),
    operation: options.operation,
    status_code: statusCode,
  };

  if (statusCode >= 500) {
    logger.error(payload, 'Mapped request failure');
    return;
  }

  logger.warn(payload, 'Mapped request failure');
}

export function rethrowMappedError(error: unknown, options: ErrorMapOptions): never {
  if (error instanceof AppError || error instanceof ZodError) {
    throw error;
  }

  if (isInvalidRedisCoordinate(error)) {
    logMappedFailure(error, options, 422);
    throw new AppError(
      422,
      'VALIDATION_ERROR',
      'Request validation failed.',
      [{ path: 'lat', message: 'Latitude is outside the supported Redis GEO range.' }],
      true,
      { cause: error },
    );
  }

  if (isIntegerOverflow(error)) {
    logMappedFailure(error, options, 422);
    throw new AppError(
      422,
      'VALIDATION_ERROR',
      'Order total exceeds the supported amount.',
      [],
      true,
      { cause: error },
    );
  }

  if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2025') {
    logMappedFailure(error, options, 404);
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.', [], true, {
      cause: error,
    });
  }

  if (isDependencyUnavailable(error) || isRetryableTransactionError(error)) {
    logMappedFailure(error, options, 503);
    throw new AppError(503, 'DEPENDENCY_UNAVAILABLE', options.unavailableMessage, [], true, {
      cause: error,
    });
  }

  logMappedFailure(error, options, 500);
  throw new AppError(500, 'INTERNAL_ERROR', 'An unexpected error occurred.', [], true, {
    cause: error,
  });
}
