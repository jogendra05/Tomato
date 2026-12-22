import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';

type ErrorResponseBody = {
  error: {
    code: string;
    message: string;
    details: unknown;
  };
  request_id: string;
};

function expectErrorShape(body: ErrorResponseBody): void {
  expect(body).toEqual(
    expect.objectContaining({
      error: expect.objectContaining({
        code: expect.any(String),
        message: expect.any(String),
        details: expect.any(Array),
      }),
      request_id: expect.any(String),
    }),
  );
  expect(body.request_id.length).toBeGreaterThan(0);
  expect(Array.isArray(body.error.details)).toBe(true);
}

describe('error format', () => {
  it('returns 404 with the standard error shape for an unknown route', async () => {
    const app = createApp();
    const response = await request(app).get('/this-route-does-not-exist');

    expect(response.status).toBe(404);
    expectErrorShape(response.body as ErrorResponseBody);
    expect(response.body.error.code).toBe('NOT_FOUND');
    expect(response.headers['x-request-id']).toBe(response.body.request_id);
  });

  it('returns 400 with the standard error shape for malformed JSON', async () => {
    const app = createApp();
    const response = await request(app)
      .post('/health/live')
      .set('Content-Type', 'application/json')
      .send('{not-json');

    expect(response.status).toBe(400);
    expectErrorShape(response.body as ErrorResponseBody);
    expect(response.body.error.code).toBe('MALFORMED_JSON');
    expect(response.headers['x-request-id']).toBe(response.body.request_id);
  });

  it('includes request_id on error responses', async () => {
    const app = createApp();
    const response = await request(app).get('/missing');

    expect(response.status).toBe(404);
    expect(typeof response.body.request_id).toBe('string');
    expect(response.body.request_id.length).toBeGreaterThan(0);
  });

  it('returns 413 PAYLOAD_TOO_LARGE for an oversized JSON body', async () => {
    const app = createApp();
    const oversizedBody = JSON.stringify({ payload: 'x'.repeat(120_000) });

    const response = await request(app)
      .post('/health/live')
      .set('Content-Type', 'application/json')
      .send(oversizedBody);

    expect(response.status).toBe(413);
    expectErrorShape(response.body as ErrorResponseBody);
    expect(response.body.error.code).toBe('PAYLOAD_TOO_LARGE');
    expect(response.headers['x-request-id']).toBe(response.body.request_id);
  });
});
