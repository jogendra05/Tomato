export const REQUEST_ID_HEADER = 'x-request-id';
export const JSON_BODY_LIMIT = '100kb';
export const HEALTH_CHECK_TIMEOUT_MS = 2000;
export const DEFAULT_API_DB_CONNECTION_LIMIT = 5;
export const DEFAULT_WORKER_DB_CONNECTION_LIMIT = 3;
// Prisma's defaults (2s wait, 5s run) reject valid work when a burst queues on the small
// connection pool of a remote database.
export const INTERACTIVE_TRANSACTION_OPTIONS = { maxWait: 10_000, timeout: 10_000 } as const;
// Dispatch keeps Prisma's 5s run limit on purpose: its transaction is a few statements, so a slow
// one is a fault to retry later, not to wait for. Only the wait for a pooled connection is longer.
export const DISPATCH_TRANSACTION_OPTIONS = { maxWait: 10_000, timeout: 5_000 } as const;
export const RATE_LIMIT_WINDOW_MS = 60_000;
