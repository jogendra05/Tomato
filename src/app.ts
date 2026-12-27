import express, { type Express, type RequestHandler } from 'express';
import type { PrismaClient } from '@prisma/client';
import helmet from 'helmet';
import type { Redis } from 'ioredis';
import { JSON_BODY_LIMIT, RATE_LIMIT_WINDOW_MS } from './config/constants.js';
import type { Env } from './config/env.js';
import { openApiDocsHtml } from './docs/html.js';
import { openApiDocument } from './docs/openapi.js';
import { publishWorkerWake } from './infrastructure/outbox/wake.js';
import { createEvalActorsRouter } from './modules/actors/eval-actors.routes.js';
import { createAuthRouter } from './modules/auth/auth.routes.js';
import { createOrderRouter } from './modules/orders/order.routes.js';
import { createPaymentWebhookRouter } from './modules/payments/webhook.routes.js';
import { createRiderOfferRouter } from './modules/dispatch/offer.routes.js';
import { createRiderLocationRouter } from './modules/riders/location.routes.js';
import { createMenuRouter } from './modules/restaurants/menu.routes.js';
import { createOpsRouter, createSupportRouter } from './modules/support/support.routes.js';
import type { SupportProvider } from './modules/support/provider.js';
import { createTrackingHub, type TrackingHub } from './modules/tracking/hub.js';
import { createTrackingRouter } from './modules/tracking/track.routes.js';
import { errorHandler, notFoundHandler } from './shared/errors/error-handler.js';
import { createHealthRouter, type HealthCheckers } from './shared/http/health.js';
import { createRateLimiter } from './shared/http/rate-limit.js';
import { captureRawBody } from './shared/http/raw-body.js';
import {
  getCurrentCorrelationId,
  getRequestId,
  requestIdMiddleware,
} from './shared/http/request-context.js';
import { getLogger } from './shared/observability/logger.js';

export type CreateAppOptions = {
  checkers?: HealthCheckers;
  env?: Env;
  prisma?: PrismaClient;
  redis?: Redis;
  trackingHub?: TrackingHub;
  supportProvider?: SupportProvider;
};

/** These requests commit outbox events. Location pings and support questions do not. */
const EVENT_WRITING_PATH = /^\/(orders|payments|riders\/[^/]+\/offers)(\/|$)/;

function wakeWorkerAfterWrite(redis: Redis): RequestHandler {
  return (req, res, next) => {
    if (req.method === 'POST' && EVENT_WRITING_PATH.test(req.path)) {
      // Runs when the handler answers, even if the client has already gone. An error answer counts
      // too, because a failure reported at commit time can still have committed.
      const sendJson = res.json.bind(res);
      res.json = (body: unknown) => {
        if (res.statusCode < 300 || res.statusCode >= 500) {
          publishWorkerWake(redis);
        }
        return sendJson(body);
      };
    }
    next();
  };
}

export function createApp(options: CreateAppOptions = {}): Express {
  const app = express();

  app.disable('x-powered-by');
  app.use(helmet());
  app.use(requestIdMiddleware);
  if (options.env && options.prisma) {
    if (options.env.TRUST_PROXY_HOPS > 0) {
      app.set('trust proxy', options.env.TRUST_PROXY_HOPS);
    }
    // Runs before body parsing so rejected floods stay cheap.
    app.use(
      '/api/payments/webhook',
      createRateLimiter({
        limit: options.env.WEBHOOK_RATE_LIMIT_PER_MINUTE,
        windowMs: RATE_LIMIT_WINDOW_MS,
      }),
    );
    app.use(
      ['/api/auth/signup', '/api/auth/login'],
      createRateLimiter({
        limit: options.env.AUTH_RATE_LIMIT_PER_MINUTE,
        windowMs: RATE_LIMIT_WINDOW_MS,
      }),
    );
    if (options.env.EVAL_ACTORS_ENABLED) {
      app.use(
        '/api/eval/actors',
        createRateLimiter({
          limit: options.env.EVAL_RATE_LIMIT_PER_MINUTE,
          windowMs: RATE_LIMIT_WINDOW_MS,
        }),
      );
    }
  }
  app.use(express.json({ limit: JSON_BODY_LIMIT, verify: captureRawBody }));
  app.use((req, _res, next) => {
    getLogger().info(
      {
        request_id: getRequestId(req),
        correlation_id: getCurrentCorrelationId(),
        method: req.method,
        path: req.path,
      },
      'request received',
    );
    next();
  });

  app.use('/health', createHealthRouter(options.checkers));
  app.get('/openapi.json', (_req, res) => {
    res.status(200).json(openApiDocument);
  });
  app.get('/docs', (_req, res) => {
    res.status(200).type('html').send(openApiDocsHtml(openApiDocument));
  });

  if (options.redis) {
    app.use('/api', wakeWorkerAfterWrite(options.redis));
  }
  if (options.env && options.prisma) {
    app.use('/api/eval', createEvalActorsRouter({ env: options.env, prisma: options.prisma }));
    app.use('/api/auth', createAuthRouter({ env: options.env, prisma: options.prisma }));
    app.use('/api/restaurants', createMenuRouter(options.prisma));
    app.use(
      '/api/orders',
      createOrderRouter({ env: options.env, prisma: options.prisma, redis: options.redis }),
    );
    if (options.redis) {
      const trackingHub =
        options.trackingHub ??
        createTrackingHub({
          prisma: options.prisma,
          redis: options.redis,
          env: options.env,
        });
      app.locals.trackingHub = trackingHub;
      app.use(
        '/api/orders',
        createTrackingRouter({
          env: options.env,
          prisma: options.prisma,
          redis: options.redis,
          hub: trackingHub,
        }),
      );
    }
    app.use(
      '/api/payments',
      createPaymentWebhookRouter({ env: options.env, prisma: options.prisma }),
    );
    app.use(
      '/api/riders',
      createRiderOfferRouter({
        env: options.env,
        prisma: options.prisma,
        redis: options.redis,
      }),
    );
    if (options.redis) {
      app.use(
        '/api/riders',
        createRiderLocationRouter({
          env: options.env,
          prisma: options.prisma,
          redis: options.redis,
        }),
      );
      app.use(
        '/api/support',
        createSupportRouter({
          env: options.env,
          prisma: options.prisma,
          redis: options.redis,
          provider: options.supportProvider,
        }),
      );
      app.use(
        '/api/ops',
        createOpsRouter({ env: options.env, prisma: options.prisma, redis: options.redis }),
      );
    }
  }

  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
