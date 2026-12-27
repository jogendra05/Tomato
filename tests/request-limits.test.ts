import { createServer, type Server } from 'node:http';
import net, { type AddressInfo } from 'node:net';
import express from 'express';
import request from 'supertest';
import { afterEach, describe, expect, it } from 'vitest';
import { withConnectionSettings } from '../src/shared/database/prisma.js';
import { errorHandler } from '../src/shared/errors/error-handler.js';
import { asyncHandler } from '../src/shared/http/async-handler.js';
import { answerUnreadableRequests } from '../src/shared/http/client-error.js';
import { requestIdMiddleware } from '../src/shared/http/request-context.js';

describe('a dependency that never answers', () => {
  it('limits every PostgreSQL query, unless the URL sets its own limit', () => {
    const url = withConnectionSettings('postgres://u:p@db:5432/tomato?sslmode=require', 5);
    expect(url).toContain('sslmode=require');
    expect(url).toContain('connection_limit=5');
    expect(url).toContain('socket_timeout=15');
    expect(withConnectionSettings('postgres://db/tomato?socket_timeout=40', 5)).toContain(
      'socket_timeout=40',
    );
  });

  it('gets 503 at the deadline, and a late result is ignored', async () => {
    let finished = false;
    const app = express();
    app.use(requestIdMiddleware);
    app.get(
      '/',
      asyncHandler(async (_req, res) => {
        await new Promise((resolve) => setTimeout(resolve, 150));
        finished = true;
        res.status(200).json({ late: true });
      }, 50),
    );
    app.use(errorHandler);
    const response = await request(app).get('/');
    expect(response.status).toBe(503);
    expect(response.body.error.code).toBe('DEPENDENCY_UNAVAILABLE');
    await expect.poll(() => finished).toBe(true);
  });
});

describe('requests that Node.js cannot parse', () => {
  let server: Server | undefined;
  afterEach(() => {
    server?.close();
  });

  it('answers on a connection that has served a request before', async () => {
    const app = express();
    app.get('/', (_req, res) => {
      res.send('fine');
    });
    server = createServer(app);
    answerUnreadableRequests(server);
    await new Promise<void>((resolve) => server!.listen(0, resolve));
    const { port } = server.address() as AddressInfo;
    const answer = await new Promise<string>((resolve, reject) => {
      let received = '';
      const socket = net.connect(port, '127.0.0.1', () =>
        socket.write('GET / HTTP/1.1\r\nHost: x\r\n\r\n'),
      );
      socket.on('data', (chunk) => {
        received += chunk.toString();
        if (received.endsWith('fine')) {
          setTimeout(() => socket.write('GET / bad\r\n\r\n'), 20);
        }
      });
      socket.on('close', () => resolve(received));
      socket.on('error', reject);
    });
    expect(answer).toContain('HTTP/1.1 200');
    expect(answer).toMatch(/HTTP\/1.1 400[^]*"code":"BAD_REQUEST"/);
  });

  it.each([
    ['a control character in a header', 'GET / HTTP/1.1\r\nHost: x\r\nA: \u0001\r\n\r\n', 400],
    ['headers that are too large', `GET / HTTP/1.1\r\nA: ${'a'.repeat(20_000)}\r\n\r\n`, 431],
  ])('answers %s with the error body', async (_name, text, status) => {
    server = createServer(express());
    answerUnreadableRequests(server);
    await new Promise<void>((resolve) => server!.listen(0, resolve));
    const { port } = server.address() as AddressInfo;
    const answer = await new Promise<string>((resolve, reject) => {
      let received = '';
      const socket = net.connect(port, '127.0.0.1', () => socket.write(text));
      socket.on('data', (chunk) => (received += chunk.toString()));
      socket.on('close', () => resolve(received));
      socket.on('error', reject);
    });
    expect(answer).toMatch(new RegExp(`^HTTP/1.1 ${status} `));
    const body = JSON.parse(answer.split('\r\n\r\n')[1]!) as Record<string, unknown>;
    expect(body).toMatchObject({ error: { details: [] }, request_id: expect.any(String) });
  });
});
