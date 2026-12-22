import { afterEach, describe, expect, it } from 'vitest';
import {
  isAlive,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  type ProcessHandle,
} from './helpers/process.js';

describe('process fail-fast on invalid environment', () => {
  let handle: ProcessHandle | undefined;

  afterEach(() => {
    if (handle && isAlive(handle.child)) {
      handle.child.kill('SIGKILL');
    }
    handle = undefined;
  });

  it('exits 1 when the API starts with missing required env', async () => {
    handle = startDistProcess(
      'api.js',
      isolatedProcessEnv({
        DATABASE_URL: '',
        JWT_SECRET: '',
        WEBHOOK_SECRET: '',
      }),
    );

    const exit = await waitForExit(handle.child, 5000);
    expect(exit.code).toBe(1);
    expect(`${handle.stdout}${handle.stderr}`).toContain('Invalid environment configuration');
    expect(`${handle.stdout}${handle.stderr}`).toContain('DATABASE_URL');
  }, 10_000);

  it('exits 1 when the worker starts with an invalid PORT', async () => {
    handle = startDistProcess('worker.js', isolatedProcessEnv({ PORT: 'not-a-port' }));

    const exit = await waitForExit(handle.child, 5000);
    expect(exit.code).toBe(1);
    expect(`${handle.stdout}${handle.stderr}`).toContain('Invalid environment configuration');
    expect(`${handle.stdout}${handle.stderr}`).toContain('PORT');
  }, 10_000);
});
