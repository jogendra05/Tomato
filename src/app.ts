import express, { type Express } from 'express';
import helmet from 'helmet';
import { JSON_BODY_LIMIT } from './config/constants.js';
import { errorHandler, notFoundHandler } from './shared/errors/error-handler.js';
import { createHealthRouter, type HealthCheckers } from './shared/http/health.js';
import { getRequestId, requestIdMiddleware } from './shared/http/request-context.js';
import { getLogger } from './shared/observability/logger.js';

export type CreateAppOptions = {
  checkers?: HealthCheckers;
};

export function createApp(options: CreateAppOptions = {}): Express {
  const app = express();

  app.disable('x-powered-by');
  app.use(helmet());
  app.use(requestIdMiddleware);
  app.use(express.json({ limit: JSON_BODY_LIMIT }));
  app.use((req, _res, next) => {
    getLogger().info(
      {
        request_id: getRequestId(req),
        method: req.method,
        path: req.path,
      },
      'request received',
    );
    next();
  });

  app.use('/health', createHealthRouter(options.checkers));

  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
