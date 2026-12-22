import { Router, type Request, type Response } from 'express';
import { HEALTH_CHECK_TIMEOUT_MS } from '../../config/constants.js';
import { asyncHandler } from './async-handler.js';
import { getLogger } from '../observability/logger.js';

export type DependencyStatus = 'up' | 'down' | 'skipped';

export type HealthCheckers = {
  postgres?: () => Promise<void>;
  redis?: () => Promise<void>;
  kafka?: () => Promise<void>;
};

async function runCheck(
  name: string,
  checker: (() => Promise<void>) | undefined,
): Promise<DependencyStatus> {
  if (!checker) {
    return 'skipped';
  }

  let timeout: NodeJS.Timeout | undefined;
  try {
    await Promise.race([
      checker(),
      new Promise<never>((_, reject) => {
        timeout = setTimeout(() => {
          reject(new Error(`${name} health check timed out`));
        }, HEALTH_CHECK_TIMEOUT_MS);
      }),
    ]);
    return 'up';
  } catch (error: unknown) {
    getLogger().warn({ err: error, dependency: name }, 'Readiness dependency check failed');
    return 'down';
  } finally {
    if (timeout) {
      clearTimeout(timeout);
    }
  }
}

export function createHealthRouter(checkers: HealthCheckers = {}): Router {
  const router = Router();

  router.get('/live', (_req: Request, res: Response) => {
    res.status(200).json({ status: 'ok' });
  });

  router.get(
    '/ready',
    asyncHandler(async (_req: Request, res: Response) => {
      const [postgres, redis, kafka] = await Promise.all([
        runCheck('postgres', checkers.postgres),
        runCheck('redis', checkers.redis),
        runCheck('kafka', checkers.kafka),
      ]);

      const checks = { postgres, redis, kafka };
      const requiredFailed = [postgres, redis, kafka].some((status) => status !== 'up');

      if (requiredFailed) {
        res.status(503).json({
          status: 'unavailable',
          checks,
        });
        return;
      }

      res.status(200).json({
        status: 'ready',
        checks,
      });
    }),
  );

  return router;
}
