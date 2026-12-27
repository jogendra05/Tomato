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

/**
 * Client errors raised by Express and its body parser before a handler runs. Matching their exact
 * shape matters: other libraries also put a `status` on errors that are not the caller's fault.
 */
function frameworkClientErrorStatus(error: unknown): number | undefined {
  if (!(error instanceof Error)) {
    return undefined;
  }
  const candidate = error as { status?: unknown; statusCode?: unknown; expose?: unknown };
  if (error instanceof URIError && candidate.status === 400) {
    return 400;
  }
  if (
    candidate.expose === true &&
    typeof candidate.status === 'number' &&
    candidate.status === candidate.statusCode &&
    candidate.status >= 400 &&
    candidate.status < 500
  ) {
    return candidate.status;
  }
  return undefined;
}

const MAX_LOGGED_NAMES = 20;

/** Says why a request was refused. Only names of fields, never their values. */
function logRejection(req: Request, statusCode: number, code: string, details: unknown[]): void {
  const body: unknown = req.body;
  getLogger().info(
    {
      request_id: getRequestId(req),
      method: req.method,
      path: req.path,
      status_code: statusCode,
      code,
      invalid: details.slice(0, MAX_LOGGED_NAMES),
      body_fields:
        typeof body === 'object' && body !== null
          ? Object.keys(body)
              .slice(0, MAX_LOGGED_NAMES)
              .map((name) => name.slice(0, 40))
          : [],
    },
    'request rejected',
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
    if (err.statusCode < 500 && err.statusCode !== 429) {
      logRejection(req, err.statusCode, err.code, err.details);
    }
    res.status(err.statusCode).json(toErrorBody(err.code, err.message, err.details, requestId));
    return;
  }

  if (err instanceof ZodError) {
    const details = err.issues.map((issue) => ({
      path: issue.path.join('.'),
      message: issue.message,
    }));
    logRejection(req, 422, 'VALIDATION_ERROR', details);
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

  const clientErrorStatus = frameworkClientErrorStatus(err);
  if (clientErrorStatus === 415) {
    res
      .status(415)
      .json(
        toErrorBody(
          'UNSUPPORTED_MEDIA_TYPE',
          'The request charset or content encoding is not supported.',
          [],
          requestId,
        ),
      );
    return;
  }
  if (clientErrorStatus !== undefined) {
    res
      .status(clientErrorStatus)
      .json(toErrorBody('BAD_REQUEST', 'The request could not be read.', [], requestId));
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
