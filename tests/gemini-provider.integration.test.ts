import { createServer, type IncomingHttpHeaders, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { PrismaClient } from '@prisma/client';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { createGeminiSupportProvider } from '../src/modules/support/provider.js';
import { resetSupportConcurrencyForTests } from '../src/modules/support/support.service.js';
import {
  captureLogs,
  insertReadyOrders,
  openDispatchFixture,
  type DispatchFixture,
} from './helpers/dispatch.js';
import { seedActors, type SeededActors } from './helpers/integration.js';

const API_KEY = 'secret-gemini-key-4711';
const SECOND_KEY = 'secret-gemini-key-0815';
const UNAVAILABLE =
  'Our AI assistant is not available right now, so here are the latest details of your order. ';
const QUESTION = 'Where is my order, asks Xanthippe?';

type Call = { url: string; headers: IncomingHttpHeaders; body: { contents: unknown[] } };
type Reply = { status?: number; body?: unknown; raw?: string; hang?: boolean };

/** The Gemini adapter against a local stand-in. The real service is never called. */
describe('Gemini support provider', () => {
  let fixture: DispatchFixture;
  let prisma: PrismaClient;
  let actors: SeededActors;
  let orderId: string;
  let server: Server;
  let baseUrl: string;
  let calls: Call[];
  let replies: Reply[];
  let openRequests = 0;

  beforeAll(async () => {
    fixture = await openDispatchFixture(1);
    ({ prisma } = fixture);
    actors = await seedActors(createApp(fixture));
    server = createServer((req, res) => {
      openRequests += 1;
      res.on('close', () => {
        openRequests -= 1;
      });
      let text = '';
      req.on('data', (chunk: Buffer) => {
        text += chunk.toString('utf8');
      });
      req.on('end', () => {
        calls.push({
          url: req.url ?? '',
          headers: req.headers,
          body: JSON.parse(text) as Call['body'],
        });
        const reply = replies.shift() ?? { status: 500 };
        if (reply.hang) {
          return;
        }
        res.writeHead(reply.status ?? 200, { 'Content-Type': 'application/json' });
        res.end(reply.raw ?? JSON.stringify(reply.body ?? {}));
      });
    });
    await new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', resolve);
    });
    baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1beta`;
  }, 60_000);

  afterAll(async () => {
    server?.closeAllConnections();
    server?.close();
    await fixture?.close();
  }, 30_000);

  beforeEach(async () => {
    calls = [];
    replies = [];
    resetSupportConcurrencyForTests();
    [orderId] = (await insertReadyOrders(prisma, actors, 1)) as [string];
  });

  async function ask(overrides: Partial<DispatchFixture['env']> = {}): Promise<{
    answer: string;
    log: string;
  }> {
    const logs = captureLogs();
    try {
      const app = createApp({
        ...fixture,
        env: {
          ...fixture.env,
          AI_ENABLED: true,
          AI_PROVIDER: 'gemini',
          AI_API_KEY: API_KEY,
          AI_MODEL: 'test-model',
          AI_BASE_URL: baseUrl,
          AI_TIMEOUT_MS: 400,
          SUPPORT_RATE_LIMIT_PER_MINUTE: 1000,
          ...overrides,
        },
      });
      const response = await request(app)
        .post('/api/support/ask')
        .set('Authorization', `Bearer ${actors.customers[0]!.token}`)
        .send({ order_id: orderId, question: QUESTION });
      expect(response.status).toBe(200);
      expect(response.body.facts.status).toBe('READY');
      return {
        answer: (response.body as { answer: string }).answer,
        log: JSON.stringify(logs.records.filter((record) => record.level >= 40)),
      };
    } finally {
      logs.restore();
    }
  }

  const says = (...parts: unknown[]): Reply => ({
    body: { candidates: [{ content: { role: 'model', parts }, finishReason: 'STOP' }] },
  });
  const calling = (name: string, extra: object = {}, id?: string): object => ({
    functionCall: { name, args: {}, ...(id ? { id } : {}) },
    ...extra,
  });
  const fixedAnswer = async (): Promise<string> => (await ask({ AI_ENABLED: false })).answer;

  it('returns the content of the model unchanged and answers parallel calls together', async () => {
    const content = {
      role: 'model',
      futureField: { nested: [1, 2] },
      parts: [
        { text: 'thinking', thought: true, thoughtSignature: 'c2lnLTA=' },
        calling('get_order_snapshot', { thoughtSignature: 'c2lnLTE=', unknown: 'kept' }, 'call-1'),
        calling('classify_order_delay', {}, 'call-2'),
      ],
    };
    replies = [
      { body: { candidates: [{ content }], usageMetadata: { totalTokenCount: 5 } } },
      says({ text: 'hidden DELIVERED', thought: true }, { text: 'Hello. {STATUS}' }),
    ];
    expect((await ask()).answer).toBe('Hello. Your order is READY.');

    expect(calls).toHaveLength(2);
    expect(calls[0]!.url).toBe('/v1beta/models/test-model:generateContent');
    expect(calls[0]!.headers['x-goog-api-key']).toBe(API_KEY);
    expect(calls[0]!.body.contents).toHaveLength(1);
    const [question, returned, results, ...rest] = calls[1]!.body.contents;
    expect(rest).toEqual([]);
    expect(question).toEqual({ role: 'user', parts: [{ text: QUESTION }] });
    expect(returned).toEqual(content);
    expect(results).toMatchObject({
      role: 'user',
      parts: [
        {
          functionResponse: {
            id: 'call-1',
            name: 'get_order_snapshot',
            response: { result: { status: 'READY' } },
          },
        },
        {
          functionResponse: {
            id: 'call-2',
            name: 'classify_order_delay',
            response: { result: { reason_code: 'NOT_DELAYED' } },
          },
        },
      ],
    });
  });

  it('declares its tools without parameters, which Gemini may refuse when empty', async () => {
    replies = [says({ text: '{STATUS}' })];
    await ask();
    const { tools } = calls[0]!.body as unknown as {
      tools: Array<{ functionDeclarations: object[] }>;
    };
    expect(tools[0]!.functionDeclarations).toHaveLength(4);
    for (const declaration of tools[0]!.functionDeclarations) {
      expect(Object.keys(declaration).sort()).toEqual(['description', 'name']);
    }
  });

  it.each<[string, Reply, string]>([
    ['HTTP 429', { status: 429, body: { error: { message: 'quota' } } }, 'rate_limited'],
    ['HTTP 500', { status: 500 }, 'unavailable'],
    ['HTTP 503', { status: 503, raw: '<html>down</html>' }, 'unavailable'],
    ['HTTP 400', { status: 400, body: { error: { message: API_KEY } } }, 'rejected'],
    ['HTTP 404 for a retired model', { status: 404 }, 'rejected'],
    ['malformed JSON', { raw: '{"candidates": [' }, 'invalid_response'],
    ['the wrong shape', { body: { candidates: 'none' } }, 'invalid_response'],
    ['no candidates', { body: {} }, 'invalid_response'],
    ['no parts', { body: { candidates: [{ content: {}, finishReason: 'SAFETY' }] } }, 'SAFETY'],
    ['empty text', { body: { candidates: [{ content: { parts: [{ text: ' ' }] } }] } }, 'no text'],
    ['a blocked prompt', { body: { promptFeedback: { blockReason: 'OTHER' } } }, 'blocked'],
    ['an unknown tool', says(calling('delete_order')), 'unknown tool'],
    ['a hanging request', { hang: true }, 'timeout'],
    ['facts of its own', says({ text: 'Your order was DELIVERED, Xanthippe.' }), 'stated facts'],
  ])('uses the fixed answer after %s and logs why', async (_name, reply, reason) => {
    const fixed = await fixedAnswer();
    replies = [reply];
    const { answer, log } = await ask();
    const noKeyWorks = ['rate_limited', 'rejected'].includes(reason);
    expect(answer).toBe(noKeyWorks ? UNAVAILABLE + fixed : fixed);
    expect(calls).toHaveLength(1);
    expect(log).toContain(reason);
    for (const secret of [API_KEY, 'Xanthippe', actors.customers[0]!.token]) {
      expect(log).not.toContain(secret);
    }
  });

  const usedKeys = (): unknown[] => calls.map((call) => call.headers['x-goog-api-key']);

  it.each([429, 400, 401, 403])('asks again with the second key after HTTP %i', async (status) => {
    replies = [{ status }, says({ text: 'Hello. {STATUS}' })];
    const { answer, log } = await ask({ AI_API_KEY_2: SECOND_KEY });
    expect(answer).toBe('Hello. Your order is READY.');
    expect(usedKeys()).toEqual([API_KEY, SECOND_KEY]);
    expect(log).toContain('trying the other key');
    expect(log).not.toContain(API_KEY);
    expect(log).not.toContain(SECOND_KEY);
  });

  it('starts the conversation again when the quota ends in the middle of it', async () => {
    replies = [
      says(calling('get_order_snapshot')),
      { status: 429 },
      says({ text: 'Hello. {STATUS}' }),
    ];
    const { answer } = await ask({ AI_API_KEY_2: SECOND_KEY });
    expect(answer).toBe('Hello. Your order is READY.');
    expect(usedKeys()).toEqual([API_KEY, API_KEY, SECOND_KEY]);
    expect(calls[2]!.body.contents).toHaveLength(1);
  });

  it('tells the customer and gives the order details when no key works', async () => {
    const fixed = await fixedAnswer();
    replies = [{ status: 429 }, { status: 429 }];
    const { answer, log } = await ask({ AI_API_KEY_2: SECOND_KEY });
    expect(answer).toBe(UNAVAILABLE + fixed);
    expect(usedKeys()).toEqual([API_KEY, SECOND_KEY]);
    expect(log).toContain('rate_limited');
  });

  it('keeps the first key when the service itself is down', async () => {
    replies = [{ status: 503 }];
    await ask({ AI_API_KEY_2: SECOND_KEY });
    expect(usedKeys()).toEqual([API_KEY]);
  });

  it('stays with the key that works, and returns to the first when that one ends', async () => {
    const provider = createGeminiSupportProvider({
      apiKeys: [API_KEY, SECOND_KEY],
      model: 'test-model',
      baseUrl,
      maxToolCalls: 4,
    });
    const complete = async (): Promise<string> =>
      await provider.complete({
        question: QUESTION,
        signal: AbortSignal.timeout(5000),
        executeTool: async () => await Promise.resolve({}),
      });
    replies = [
      { status: 429 },
      says({ text: 'one' }),
      says({ text: 'two' }),
      { status: 429 },
      says({ text: 'three' }),
    ];
    expect([await complete(), await complete(), await complete()]).toEqual(['one', 'two', 'three']);
    expect(usedKeys()).toEqual([API_KEY, SECOND_KEY, SECOND_KEY, SECOND_KEY, API_KEY]);
  });

  it('gives up on a model that keeps calling tools', async () => {
    replies = Array.from({ length: 20 }, () => says(calling('get_order_timeline')));
    const { answer, log } = await ask({ AI_TIMEOUT_MS: 5000 });
    expect(answer).toBe(await fixedAnswer());
    expect(log).toContain('tool_limit');
    expect(calls).toHaveLength(fixture.env.AI_MAX_TOOL_CALLS + 1);
  });

  it('leaves no request open after a timeout', async () => {
    replies = [{ hang: true }];
    await ask();
    await new Promise((resolve) => {
      setTimeout(resolve, 100);
    });
    expect(openRequests).toBe(0);
  });

  it.each([{ AI_MODEL: '' }, { AI_API_KEY: '' }, { AI_PROVIDER: 'unknown' }])(
    'asks no model and says so once when the configuration is incomplete: %j',
    async (missing) => {
      const { answer, log } = await ask(missing);
      expect(answer).toBe(await fixedAnswer());
      expect(calls).toEqual([]);
      expect(log).toContain('AI_MODEL');
      expect(log).not.toContain(API_KEY);
    },
  );
});
