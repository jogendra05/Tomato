import { once } from 'node:events';
import type { PrismaClient } from '@prisma/client';
import express, { type Express } from 'express';
import request from 'supertest';
import { describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { parseEnv } from '../src/config/env.js';
import { errorHandler } from '../src/shared/errors/error-handler.js';
import { createRateLimiter } from '../src/shared/http/rate-limit.js';
import { VALID_ENV } from './helpers/valid-env.js';

const WINDOW_MS = 60_000;

function limitedApp(options: { limit: number; maxTrackedClients?: number }) {
  const clock = { now: 1_000_000 };
  const app = express();
  app.set('trust proxy', 1);
  app.use(createRateLimiter({ ...options, windowMs: WINDOW_MS, now: () => clock.now }));
  app.get('/', (_req, res) => {
    res.sendStatus(200);
  });
  app.use(errorHandler);
  const hit = async (ip: string) => await request(app).get('/').set('X-Forwarded-For', ip);
  return { clock, hit };
}

/** The evaluator hook and webhook need minimum flood protection. */
describe('rate limiter', () => {
  it('limits each client, reports Retry-After and resets after the window', async () => {
    const { clock, hit } = limitedApp({ limit: 2 });
    expect((await hit('10.0.0.1')).status).toBe(200);
    clock.now += 20_500;
    expect((await hit('10.0.0.1')).status).toBe(200);

    const limited = await hit('10.0.0.1');
    expect([limited.status, limited.body.error.code]).toEqual([429, 'RATE_LIMITED']);
    expect(limited.headers['retry-after']).toBe('40');
    expect((await hit('10.0.0.2')).status).toBe(200);

    clock.now += 39_499;
    const last = await hit('10.0.0.1');
    expect([last.status, last.headers['retry-after']]).toEqual([429, '1']);
    clock.now += 1;
    expect((await hit('10.0.0.1')).status).toBe(200);
  });

  it('bounds memory by forgetting only the oldest client', async () => {
    const { hit } = limitedApp({ limit: 1, maxTrackedClients: 2 });
    expect((await hit('10.0.0.1')).status).toBe(200);
    expect((await hit('10.0.0.2')).status).toBe(200);
    expect((await hit('10.0.0.2')).status).toBe(429);
    expect((await hit('10.0.0.3')).status).toBe(200);
    expect((await hit('10.0.0.2')).status).toBe(429);
    expect((await hit('10.0.0.3')).status).toBe(429);
    expect((await hit('10.0.0.1')).status).toBe(200);
  });
});

describe('rate limits in the app', () => {
  const untouchedPrisma = {} as PrismaClient;

  function appWith(overrides: NodeJS.ProcessEnv): Express {
    return createApp({ env: parseEnv({ ...VALID_ENV, ...overrides }), prisma: untouchedPrisma });
  }

  /** Neither request reaches the database: the signature and the body are invalid. */
  async function statuses(app: Express, url: string, forwardedFor: string[]): Promise<number[]> {
    const result: number[] = [];
    for (const ip of forwardedFor) {
      result.push(
        (await request(app).post(url).set('X-Forwarded-For', ip).send({ riders: -1 })).status,
      );
    }
    return result;
  }

  const WEBHOOK = '/api/payments/webhook';
  const EVAL = '/api/eval/actors';

  it('ignores X-Forwarded-For by default, so it cannot evade the limit', async () => {
    const app = appWith({ WEBHOOK_RATE_LIMIT_PER_MINUTE: '2' });
    expect(await statuses(app, WEBHOOK, ['1.1.1.1', '2.2.2.2', '3.3.3.3'])).toEqual([
      400, 400, 429,
    ]);
  });

  it('separates clients behind one trusted proxy and ignores addresses they prepend', async () => {
    const app = appWith({ WEBHOOK_RATE_LIMIT_PER_MINUTE: '1', TRUST_PROXY_HOPS: '1' });
    const forwarded = ['1.1.1.1', '2.2.2.2', '9.9.9.9, 1.1.1.1', '8.8.8.8, 2.2.2.2'];
    expect(await statuses(app, WEBHOOK, forwarded)).toEqual([400, 400, 429, 429]);
  });

  it('limits both routes separately, before reading the body, and leaves others alone', async () => {
    const app = appWith({
      EVAL_ACTORS_ENABLED: 'true',
      EVAL_RATE_LIMIT_PER_MINUTE: '1',
      WEBHOOK_RATE_LIMIT_PER_MINUTE: '1',
    });
    expect(await statuses(app, EVAL, ['', ''])).toEqual([422, 429]);
    expect(await statuses(app, WEBHOOK, ['', ''])).toEqual([400, 429]);
    for (const url of [EVAL, WEBHOOK, `${EVAL}/`, WEBHOOK.toUpperCase()]) {
      const malformed = await request(app)
        .post(url)
        .set('Content-Type', 'application/json')
        .send('{');
      expect([url, malformed.status]).toEqual([url, 429]);
      expect(Number(malformed.headers['retry-after'])).toBeGreaterThan(0);
    }
    expect((await request(app).get('/health/live')).status).toBe(200);
    expect((await request(app).post('/api/orders').send({})).status).toBe(401);
  });

  it('keeps 404 for a disabled evaluator hook however often it is called', async () => {
    const app = appWith({ EVAL_RATE_LIMIT_PER_MINUTE: '1' });
    expect(await statuses(app, EVAL, ['', '', ''])).toEqual([404, 404, 404]);
  });

  it('does not limit the evaluator workload with default settings', async () => {
    const app = appWith({ EVAL_ACTORS_ENABLED: 'true' });
    // One listening server: supertest would otherwise open and close one for every request.
    const server = app.listen(0, '127.0.0.1');
    try {
      await once(server, 'listening');
      const burst = async (url: string, count: number): Promise<number[]> => {
        const result: number[] = [];
        while (result.length < count) {
          const batch = Array.from({ length: Math.min(50, count - result.length) }, () =>
            request(server).post(url).send({ riders: -1 }),
          );
          result.push(...(await Promise.all(batch)).map((response) => response.status));
        }
        return result;
      };
      // The brief's 300 orders in two minutes, paid at once from one address, plus retries.
      expect(await burst(WEBHOOK, 600)).toEqual(Array(600).fill(400));
      expect(await burst(EVAL, 30)).toEqual(Array(30).fill(422));
    } finally {
      server.closeAllConnections();
      server.close();
    }
  }, 30_000);
});
