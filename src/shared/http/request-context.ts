import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import type { NextFunction, Request, Response } from 'express';
import { REQUEST_ID_HEADER } from '../../config/constants.js';

const requestIds = new WeakMap<Request, string>();
const requestContext = new AsyncLocalStorage<{
  requestId: string;
  correlationId: string;
  causationId?: string;
}>();

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function readIncomingRequestId(req: Request): string | undefined {
  const header = req.header(REQUEST_ID_HEADER);
  if (!header) {
    return undefined;
  }
  const trimmed = header.trim();
  if (trimmed.length === 0 || trimmed.length > 128) {
    return undefined;
  }
  return trimmed;
}

export function requestIdMiddleware(req: Request, res: Response, next: NextFunction): void {
  const requestId = readIncomingRequestId(req) ?? randomUUID();
  requestIds.set(req, requestId);
  res.setHeader(REQUEST_ID_HEADER, requestId);
  // Event envelopes require a UUID. A client may send any request ID, so a non-UUID one gets
  // a generated correlation ID; the request log line records both.
  const correlationId = UUID_PATTERN.test(requestId) ? requestId.toLowerCase() : randomUUID();
  requestContext.run({ requestId, correlationId }, () => {
    next();
  });
}

export function getRequestId(req: Request): string {
  return requestIds.get(req) ?? requestContext.getStore()?.requestId ?? 'unknown';
}

export function getCurrentRequestId(): string {
  return requestContext.getStore()?.requestId ?? 'unknown';
}

export function getCurrentCorrelationId(): string | undefined {
  return requestContext.getStore()?.correlationId;
}

/** Set only while handling an event: the ID of the event that caused the current work. */
export function getCurrentCausationId(): string | undefined {
  return requestContext.getStore()?.causationId;
}

/** Events and logs written by `run` keep the correlation ID of the event being handled. */
export function runWithEventContext<T>(
  event: { correlationId: string; causationId?: string },
  run: () => Promise<T>,
): Promise<T> {
  return requestContext.run({ requestId: event.correlationId, ...event }, run);
}
