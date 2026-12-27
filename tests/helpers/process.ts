import { spawn, type ChildProcess } from 'node:child_process';
import { existsSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');

export const DUMMY_PROCESS_ENV: NodeJS.ProcessEnv = {
  NODE_ENV: 'test',
  PORT: '3999',
  LOG_LEVEL: 'info',
  DATABASE_URL: 'postgres://user:pass@127.0.0.1:1/tomato',
  REDIS_URL: 'redis://127.0.0.1:1',
  KAFKA_BROKERS: '127.0.0.1:1',
  JWT_SECRET: 'test-jwt-secret-that-is-at-least-32-bytes',
  WEBHOOK_SECRET: 'test-webhook-secret',
  // Set here, so that a real key in a local .env is never used by a test.
  AI_ENABLED: 'false',
  AI_API_KEY: '',
  AI_API_KEY_2: '',
};

export type ProcessHandle = {
  child: ChildProcess;
  stdout: string;
  stderr: string;
};

export function isolatedProcessEnv(overrides: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  return {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    ...DUMMY_PROCESS_ENV,
    ...overrides,
  };
}

export function startDistProcess(
  entryName: 'api.js' | 'worker.js',
  env: NodeJS.ProcessEnv,
): ProcessHandle {
  const entry = path.join(repoRoot, 'dist', entryName);
  if (!existsSync(entry)) {
    throw new Error(`dist/${entryName} is missing; run npm run build before this test`);
  }

  const child = spawn(process.execPath, [entry], {
    cwd: repoRoot,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  const handle: ProcessHandle = { child, stdout: '', stderr: '' };
  child.stdout?.on('data', (chunk: Buffer) => {
    handle.stdout += chunk.toString('utf8');
  });
  child.stderr?.on('data', (chunk: Buffer) => {
    handle.stderr += chunk.toString('utf8');
  });
  return handle;
}

export function isAlive(child: ChildProcess): boolean {
  return child.exitCode === null && child.signalCode === null;
}

export async function waitForExit(
  child: ChildProcess,
  timeoutMs: number,
): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return { code: child.exitCode, signal: child.signalCode };
  }

  return await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(`Process did not exit within ${timeoutMs}ms`));
    }, timeoutMs);

    child.once('exit', (code, signal) => {
      clearTimeout(timeout);
      resolve({ code, signal });
    });
  });
}

export async function waitForOutput(
  handle: ProcessHandle,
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
        `Process exited before logging "${pattern}". stdout=${handle.stdout} stderr=${handle.stderr}`,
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

export async function getFreePort(): Promise<number> {
  return await new Promise((resolve, reject) => {
    const server = net.createServer();
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      if (!address || typeof address === 'string') {
        server.close();
        reject(new Error('Failed to allocate a free TCP port'));
        return;
      }
      const { port } = address;
      server.close((error) => {
        if (error) {
          reject(error);
          return;
        }
        resolve(port);
      });
    });
    server.on('error', reject);
  });
}
