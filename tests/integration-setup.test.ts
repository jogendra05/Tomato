import { spawn } from 'node:child_process';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { repoRoot, waitForExit, type ProcessHandle } from './helpers/process.js';

const UNREACHABLE = {
  TOMATO_TEST_DATABASE_URL: 'postgres://user:hunter2@127.0.0.1:1/tomato',
  TOMATO_TEST_REDIS_URL: 'redis://127.0.0.1:1',
  TOMATO_TEST_KAFKA_BROKERS: '127.0.0.1:1',
};

async function runVitest(
  project: string,
  filter: string,
  env: NodeJS.ProcessEnv,
): Promise<{ code: number | null; output: string }> {
  const child = spawn(
    process.execPath,
    [path.join(repoRoot, 'node_modules/vitest/vitest.mjs'), 'run', '--project', project, filter],
    {
      cwd: repoRoot,
      env: { PATH: process.env.PATH, HOME: process.env.HOME, NO_COLOR: '1', ...env },
      stdio: ['ignore', 'pipe', 'pipe'],
    },
  );
  const handle: ProcessHandle = { child, stdout: '', stderr: '' };
  child.stdout.on('data', (chunk: Buffer) => {
    handle.stdout += chunk.toString();
  });
  child.stderr.on('data', (chunk: Buffer) => {
    handle.stderr += chunk.toString();
  });
  const { code } = await waitForExit(child, 40_000);
  return { code, output: handle.stdout + handle.stderr };
}

/** G1-14: missing infrastructure must fail the integration run, never skip it. */
describe('integration project without infrastructure', () => {
  it('fails and names every missing variable', async () => {
    const { code, output } = await runVitest('integration', 'orders.integration', {});
    expect(code).not.toBe(0);
    for (const name of Object.keys(UNREACHABLE)) {
      expect(output).toContain(name);
    }
    expect(output).toContain('test:unit');
  }, 45_000);

  it('fails and names every unreachable service without printing credentials', async () => {
    const { code, output } = await runVitest('integration', 'orders.integration', UNREACHABLE);
    expect(code).not.toBe(0);
    expect(output).toMatch(/not usable: PostgreSQL.*, Redis, Kafka/);
    expect(output).not.toContain('hunter2');
  }, 45_000);

  it('runs the unit project with no variables at all', async () => {
    const { code, output } = await runVitest('unit', 'jwt.test', {});
    expect(output).toMatch(/Tests\s+\d+ passed/);
    expect(output).not.toMatch(/skipped/);
    expect(code).toBe(0);
  }, 45_000);
});
