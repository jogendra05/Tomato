import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import type { NextFunction, Request, Response } from 'express';
import { REQUEST_ID_HEADER } from '../../config/constants.js';

const requestIds = new WeakMap<Request, string>();
const requestContext = new AsyncLocalStorage<{ requestId: string }>();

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
  requestContext.run({ requestId }, () => {
    next();
  });
}

export function getRequestId(req: Request): string {
  return requestIds.get(req) ?? requestContext.getStore()?.requestId ?? 'unknown';
}

export function getCurrentRequestId(): string {
  return requestContext.getStore()?.requestId ?? 'unknown';
}
