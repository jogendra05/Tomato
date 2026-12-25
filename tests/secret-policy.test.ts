import { readFileSync } from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { parseEnv } from '../src/config/env.js';
import {
  isAlive,
  isolatedProcessEnv,
  repoRoot,
  startDistProcess,
  waitForExit,
  type ProcessHandle,
} from './helpers/process.js';
import { VALID_ENV } from './helpers/valid-env.js';

const STRONG_JWT = '8f1c5b0e7d2a49c6b3e8f7a1d0c4b9e2';
const EVALUATOR_WEBHOOK_SECRET = 'whsec_aiopen_r2_test';

function exampleValue(name: string): string {
  const example = readFileSync(path.join(repoRoot, '.env.example'), 'utf8');
  const value = new RegExp(`^${name}=(.+)$`, 'm').exec(example)?.[1];
  if (!value) {
    throw new Error(`${name} is missing from .env.example`);
  }
  return value;
}

function parse(overrides: NodeJS.ProcessEnv) {
  return parseEnv({
    ...VALID_ENV,
    JWT_SECRET: STRONG_JWT,
    WEBHOOK_SECRET: EVALUATOR_WEBHOOK_SECRET,
    ...overrides,
  });
}

/** G1-02: published or weak secrets must never sign tokens or webhooks. */
describe.each(['production', 'development'])('secret policy with NODE_ENV=%s', (NODE_ENV) => {
  it("accepts a strong JWT secret with the evaluator's fixed webhook secret", () => {
    expect(parse({ NODE_ENV }).WEBHOOK_SECRET).toBe(EVALUATOR_WEBHOOK_SECRET);
  });

  it.each(['JWT_SECRET', 'WEBHOOK_SECRET'])('rejects the .env.example value of %s', (name) => {
    expect(() => parse({ NODE_ENV, [name]: exampleValue(name) })).toThrowError(name);
  });

  it.each([
    'replace-with-a-much-longer-random-secret-value',
    ' REPLACE_ME_replace_me_replace_me_replace_me',
    'changeme-changeme-changeme-changeme',
    'change-this-secret-before-you-deploy-it',
    '<a long random secret of 32 bytes or more>',
    'test-jwt-secret-that-is-at-least-32-bytes',
  ])('rejects the long JWT placeholder %s', (JWT_SECRET) => {
    expect(() => parse({ NODE_ENV, JWT_SECRET })).toThrowError('JWT_SECRET');
  });

  it.each(['test-webhook-secret', '<your webhook secret>', 'fifteen-bytes-x', 'x'])(
    'rejects the webhook secret %s',
    (WEBHOOK_SECRET) => {
      expect(() => parse({ NODE_ENV, WEBHOOK_SECRET })).toThrowError('WEBHOOK_SECRET');
    },
  );

  it('accepts a 16-byte webhook secret', () => {
    expect(parse({ NODE_ENV, WEBHOOK_SECRET: 'sixteen-bytes-ok' }).WEBHOOK_SECRET).toHaveLength(16);
  });

  it('counts JWT secret length in bytes', () => {
    expect(() => parse({ NODE_ENV, JWT_SECRET: 'k'.repeat(31) })).toThrowError('JWT_SECRET');
    expect(() => parse({ NODE_ENV, JWT_SECRET: 'é'.repeat(15) })).toThrowError('JWT_SECRET');
    expect(parse({ NODE_ENV, JWT_SECRET: 'k'.repeat(32) }).JWT_SECRET).toHaveLength(32);
    expect(parse({ NODE_ENV, JWT_SECRET: 'é'.repeat(16) }).JWT_SECRET).toHaveLength(16);
  });

  it('names the variable but never the value in the error', () => {
    const JWT_SECRET = 'replace-with-VALUE-THAT-MUST-NOT-LEAK';
    let message = '';
    try {
      parse({ NODE_ENV, JWT_SECRET });
    } catch (error: unknown) {
      message = String(error);
    }
    expect(message).toContain('JWT_SECRET');
    expect(message).not.toContain('MUST-NOT-LEAK');
  });
});

describe('secret policy at process startup', () => {
  let handle: ProcessHandle | undefined;

  afterEach(() => {
    if (handle && isAlive(handle.child)) {
      handle.child.kill('SIGKILL');
    }
  });

  it.each([
    ['api.js', 'production'],
    ['worker.js', 'production'],
    ['api.js', 'development'],
    ['worker.js', 'development'],
  ] as const)(
    '%s exits 1 in %s with the example secrets and does not print them',
    async (entry, NODE_ENV) => {
      const secrets = {
        JWT_SECRET: exampleValue('JWT_SECRET'),
        WEBHOOK_SECRET: exampleValue('WEBHOOK_SECRET'),
      };
      handle = startDistProcess(entry, isolatedProcessEnv({ NODE_ENV, ...secrets }));
      expect((await waitForExit(handle.child, 5000)).code).toBe(1);
      const output = handle.stdout + handle.stderr;
      expect(output).toContain('JWT_SECRET');
      expect(output).toContain('WEBHOOK_SECRET');
      expect(output).not.toContain(secrets.JWT_SECRET);
      expect(output).not.toContain(secrets.WEBHOOK_SECRET);
    },
  );
});

describe('token files', () => {
  it.each(['.gitignore', '.dockerignore'])('are excluded by %s', (name) => {
    const lines = readFileSync(path.join(repoRoot, name), 'utf8').split('\n');
    expect(lines).toContain('*.token');
  });
});
