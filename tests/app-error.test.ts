import express from 'express';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { AppError } from '../src/shared/errors/app-error.js';
import { errorHandler, notFoundHandler } from '../src/shared/errors/error-handler.js';
import { requestIdMiddleware } from '../src/shared/http/request-context.js';

function createErrorTestApp(): express.Express {
  const app = express();
  app.use(requestIdMiddleware);
  app.get('/boom', (_req, _res, next) => {
    next(
      new AppError(
        409,
        'INVALID_ORDER_TRANSITION',
        'The order cannot move from READY to ACCEPTED.',
      ),
    );
  });
  app.use(notFoundHandler);
  app.use(errorHandler);
  return app;
}

describe('AppError mapping', () => {
  it('maps AppError to the standard error response shape', async () => {
    const response = await request(createErrorTestApp()).get('/boom');

    expect(response.status).toBe(409);
    expect(response.body).toEqual({
      error: {
        code: 'INVALID_ORDER_TRANSITION',
        message: 'The order cannot move from READY to ACCEPTED.',
        details: [],
      },
      request_id: expect.any(String),
    });
    expect(response.body.request_id.length).toBeGreaterThan(0);
  });
});
