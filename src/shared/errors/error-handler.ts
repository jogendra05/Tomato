import type { NextFunction, Request, Response } from 'express';
import { ZodError } from 'zod';
import { getLogger } from '../observability/logger.js';
import { getRequestId } from '../http/request-context.js';
import { AppError, isAppError } from './app-error.js';

type ErrorBody = {
  error: {
    code: string;
    message: string;
    details: unknown[];
  };
  request_id: string;
};

function toErrorBody(
  code: string,
  message: string,
  details: unknown[],
  requestId: string,
): ErrorBody {
  return {
    error: {
      code,
      message,
      details,
    },
    request_id: requestId,
  };
}

function isJsonSyntaxError(error: unknown): boolean {
  return (
    error instanceof SyntaxError &&
    'status' in error &&
    (error as { status?: unknown }).status === 400 &&
    'body' in error
  );
}

function isPayloadTooLargeError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }

  const candidate = error as { status?: unknown; statusCode?: unknown; type?: unknown };
  return (
    candidate.type === 'entity.too.large' ||
    candidate.status === 413 ||
    candidate.statusCode === 413
  );
}

export function notFoundHandler(req: Request, res: Response): void {
  res
    .status(404)
    .json(toErrorBody('NOT_FOUND', 'The requested resource was not found.', [], getRequestId(req)));
}

export function errorHandler(err: unknown, req: Request, res: Response, next: NextFunction): void {
  if (res.headersSent) {
    next(err);
    return;
  }

  const requestId = getRequestId(req);
  const logger = getLogger();

  if (isAppError(err)) {
    if (err.statusCode >= 500) {
      logger.error({ err, cause: err.cause, request_id: requestId, code: err.code }, err.message);
    }
    res.status(err.statusCode).json(toErrorBody(err.code, err.message, err.details, requestId));
    return;
  }

  if (err instanceof ZodError) {
    const details = err.issues.map((issue) => ({
      path: issue.path.join('.'),
      message: issue.message,
    }));
    res
      .status(422)
      .json(toErrorBody('VALIDATION_ERROR', 'Request validation failed.', details, requestId));
    return;
  }

  if (isJsonSyntaxError(err)) {
    res
      .status(400)
      .json(toErrorBody('MALFORMED_JSON', 'Request body is not valid JSON.', [], requestId));
    return;
  }

  if (isPayloadTooLargeError(err)) {
    res
      .status(413)
      .json(
        toErrorBody('PAYLOAD_TOO_LARGE', 'Request body exceeds the allowed size.', [], requestId),
      );
    return;
  }

  logger.error({ err, request_id: requestId }, 'Unhandled request error');
  res
    .status(500)
    .json(toErrorBody('INTERNAL_ERROR', 'An unexpected error occurred.', [], requestId));
}

export function serviceUnavailable(message: string, details: unknown[] = []): AppError {
  return new AppError(503, 'DEPENDENCY_UNAVAILABLE', message, details);
}
