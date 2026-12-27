import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';

describe('health', () => {
  it('returns 200 { status: "ok" } from /health/live even when checkers would fail', async () => {
    const app = createApp({
      checkers: {
        postgres: async () => {
          throw new Error('postgres down');
        },
        redis: async () => {
          throw new Error('redis down');
        },
        kafka: async () => {
          throw new Error('kafka down');
        },
      },
    });

    const response = await request(app).get('/health/live');

    expect(response.status).toBe(200);
    expect(response.body).toEqual({ status: 'ok' });
  });

  it('returns 200 from /health when injected checkers succeed', async () => {
    const app = createApp({
      checkers: {
        postgres: async () => undefined,
        redis: async () => undefined,
        kafka: async () => undefined,
      },
    });

    const response = await request(app).get('/health');

    expect(response.status).toBe(200);
    expect(response.body).toEqual({
      status: 'ready',
      checks: {
        postgres: 'up',
        redis: 'up',
        kafka: 'up',
      },
    });
  });

  it('returns 503 from /health when checkers are omitted and does not throw', async () => {
    const app = createApp();
    const response = await request(app).get('/health');

    expect(response.status).toBe(503);
    expect(response.body).toEqual({
      status: 'unavailable',
      checks: {
        postgres: 'skipped',
        redis: 'skipped',
        kafka: 'skipped',
      },
    });
  });

  it('returns 503 from /health when a checker fails and does not throw', async () => {
    const app = createApp({
      checkers: {
        postgres: async () => {
          throw new Error('postgres unavailable');
        },
        redis: async () => undefined,
        kafka: async () => undefined,
      },
    });

    const response = await request(app).get('/health');

    expect(response.status).toBe(503);
    expect(response.body.status).toBe('unavailable');
    expect(response.body.checks).toEqual({
      postgres: 'down',
      redis: 'up',
      kafka: 'up',
    });
  });

  it('returns 503 from /health when a checker hangs past the timeout', async () => {
    const app = createApp({
      checkers: {
        postgres: async () => undefined,
        redis: () =>
          new Promise(() => {
            // Intentionally never resolves so the health timeout path is exercised.
          }),
        kafka: async () => undefined,
      },
    });

    const started = Date.now();
    const response = await request(app).get('/health');
    const elapsedMs = Date.now() - started;

    expect(response.status).toBe(503);
    expect(response.body.status).toBe('unavailable');
    expect(response.body.checks).toEqual({
      postgres: 'up',
      redis: 'down',
      kafka: 'up',
    });
    expect(elapsedMs).toBeGreaterThanOrEqual(1900);
    expect(elapsedMs).toBeLessThan(5000);
  }, 10_000);

  it('no longer serves /health/ready', async () => {
    const response = await request(createApp()).get('/health/ready');

    expect(response.status).toBe(404);
  });
});
