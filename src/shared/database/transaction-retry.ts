import { isRetryableTransactionError } from '../errors/map-error.js';
import { getLogger } from '../observability/logger.js';

const MAX_ATTEMPTS = 3;
const RETRY_BASE_DELAY_MS = 25;

/**
 * Repeats a transaction that PostgreSQL rolled back because of a deadlock or serialization
 * failure. Nothing was committed, so this is safe. Every other error, including an unknown commit
 * result, is passed on at once.
 */
export async function withTransactionRetry<T>(
  operation: string,
  run: () => Promise<T>,
): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await run();
    } catch (error: unknown) {
      if (attempt >= MAX_ATTEMPTS || !isRetryableTransactionError(error)) {
        throw error;
      }
      getLogger().warn({ err: error, operation, attempt }, 'Transaction conflict; retrying');
      const delayMs = RETRY_BASE_DELAY_MS * attempt * (1 + Math.random());
      await new Promise((resolve) => {
        setTimeout(resolve, delayMs);
      });
    }
  }
}
