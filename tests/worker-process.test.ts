import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const workerEntry = path.join(repoRoot, 'dist', 'worker.js');

const DUMMY_WORKER_ENV: NodeJS.ProcessEnv = {
  NODE_ENV: 'test',
  PORT: '3999',
  LOG_LEVEL: 'info',
  DATABASE_URL: 'postgres://user:pass@127.0.0.1:1/tomato',
  DIRECT_URL: 'postgres://user:pass@127.0.0.1:1/tomato',
  REDIS_URL: 'redis://127.0.0.1:1',
  KAFKA_BROKERS: '127.0.0.1:1',
  JWT_SECRET: 'test-jwt-secret-that-is-at-least-32-bytes',
  WEBHOOK_SECRET: 'test-webhook-secret',
};

type WorkerHandle = {
  child: ChildProcess;
  stdout: string;
  stderr: string;
};

function startWorker(): WorkerHandle {
  if (!existsSync(workerEntry)) {
    throw new Error('dist/worker.js is missing; run npm run build before this test');
  }

  const child = spawn(process.execPath, [workerEntry], {
    cwd: repoRoot,
    env: {
      ...process.env,
      ...DUMMY_WORKER_ENV,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  const handle: WorkerHandle = { child, stdout: '', stderr: '' };
  child.stdout?.on('data', (chunk: Buffer) => {
    handle.stdout += chunk.toString('utf8');
  });
  child.stderr?.on('data', (chunk: Buffer) => {
    handle.stderr += chunk.toString('utf8');
  });
  return handle;
}

function isAlive(child: ChildProcess): boolean {
  return child.exitCode === null && child.signalCode === null;
}

async function waitForExit(
  child: ChildProcess,
  timeoutMs: number,
): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return { code: child.exitCode, signal: child.signalCode };
  }

  return await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(`Worker did not exit within ${timeoutMs}ms`));
    }, timeoutMs);

    child.once('exit', (code, signal) => {
      clearTimeout(timeout);
      resolve({ code, signal });
    });
  });
}

async function waitForStdout(
  handle: WorkerHandle,
  pattern: string,
  timeoutMs: number,
): Promise<void> {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (handle.stdout.includes(pattern) || handle.stderr.includes(pattern)) {
      return;
    }
    if (!isAlive(handle.child)) {
      throw new Error(
        `Worker exited before logging "${pattern}". stdout=${handle.stdout} stderr=${handle.stderr}`,
      );
    }
    await new Promise((resolve) => {
      setTimeout(resolve, 50);
    });
  }
  throw new Error(
    `Timed out waiting for "${pattern}". stdout=${handle.stdout} stderr=${handle.stderr}`,
  );
}

describe('worker process', () => {
  let handle: WorkerHandle | undefined;

  afterEach(() => {
    if (handle && isAlive(handle.child)) {
      handle.child.kill('SIGKILL');
    }
    handle = undefined;
  });

  it('stays alive beyond 2 seconds, exits 0 on SIGTERM, and survives repeated SIGTERM', async () => {
    handle = startWorker();
    await waitForStdout(handle, 'Worker process started and waiting', 5000);

    await new Promise((resolve) => {
      setTimeout(resolve, 2100);
    });

    expect(isAlive(handle.child)).toBe(true);
    expect(handle.child.exitCode).toBeNull();

    handle.child.kill('SIGTERM');
    handle.child.kill('SIGTERM');

    const exit = await waitForExit(handle.child, 8000);
    expect(exit.signal).toBeNull();
    expect(exit.code).toBe(0);
    expect(handle.stdout).toContain('Shutdown complete');
  }, 20_000);

  it('exits 0 on SIGINT after remaining alive', async () => {
    handle = startWorker();
    await waitForStdout(handle, 'Worker process started and waiting', 5000);

    await new Promise((resolve) => {
      setTimeout(resolve, 500);
    });

    expect(isAlive(handle.child)).toBe(true);
    handle.child.kill('SIGINT');

    const exit = await waitForExit(handle.child, 8000);
    expect(exit.signal).toBeNull();
    expect(exit.code).toBe(0);
    expect(handle.stdout).toContain('Shutdown complete');
  }, 20_000);

  it('exits 0 on SIGTERM after stdout and stderr pipes are closed', async () => {
    handle = startWorker();
    await waitForStdout(handle, 'Worker process started and waiting', 5000);

    handle.child.stdout?.destroy();
    handle.child.stderr?.destroy();
    handle.child.kill('SIGTERM');

    const exit = await waitForExit(handle.child, 5000);
    expect(exit.signal).toBeNull();
    expect(exit.code).toBe(0);
  }, 15_000);
});
