import type { NextFunction, Request, RequestHandler, Response } from 'express';
import { AppError } from '../errors/app-error.js';

const DEFAULT_MAX_TRACKED_CLIENTS = 10_000;

type Window = { startedAt: number; count: number };

/**
 * Fixed-window limit per client, held in process memory. The deployment runs one API replica,
 * so no shared store is needed. Memory is bounded by evicting the oldest window.
 */
export function createRateLimiter(options: {
  limit: number;
  windowMs: number;
  maxTrackedClients?: number;
  now?: () => number;
  /** Default: the client IP. */
  clientKey?: (req: Request) => string | undefined;
}): RequestHandler {
  const now = options.now ?? Date.now;
  const maxTrackedClients = options.maxTrackedClients ?? DEFAULT_MAX_TRACKED_CLIENTS;
  // Entries are re-inserted when their window restarts, so iteration order is oldest first.
  const windows = new Map<string, Window>();

  return (req: Request, res: Response, next: NextFunction): void => {
    const key = options.clientKey?.(req) ?? req.ip ?? 'unknown';
    const currentTime = now();
    let window = windows.get(key);

    if (!window || currentTime - window.startedAt >= options.windowMs) {
      windows.delete(key);
      if (windows.size >= maxTrackedClients) {
        const oldest = windows.keys().next();
        if (!oldest.done) {
          windows.delete(oldest.value);
        }
      }
      window = { startedAt: currentTime, count: 0 };
      windows.set(key, window);
    }

    window.count += 1;
    if (window.count > options.limit) {
      const retryAfterMs = window.startedAt + options.windowMs - currentTime;
      res.setHeader('Retry-After', String(Math.max(1, Math.ceil(retryAfterMs / 1000))));
      next(new AppError(429, 'RATE_LIMITED', 'Too many requests. Try again later.'));
      return;
    }
    next();
  };
}
