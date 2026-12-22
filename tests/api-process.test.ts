import { afterEach, describe, expect, it } from 'vitest';
import {
  getFreePort,
  isAlive,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';

describe('API process', () => {
  let handle: ProcessHandle | undefined;

  afterEach(() => {
    if (handle && isAlive(handle.child)) {
      handle.child.kill('SIGKILL');
    }
    handle = undefined;
  });

  it('serves /health/live without a database and reports down dependencies on /health/ready', async () => {
    const port = await getFreePort();
    handle = startDistProcess('api.js', isolatedProcessEnv({ PORT: String(port) }));
    await waitForOutput(handle, 'API process listening', 5000);

    const live = await fetch(`http://127.0.0.1:${port}/health/live`);
    expect(live.status).toBe(200);
    expect(await live.json()).toEqual({ status: 'ok' });

    const ready = await fetch(`http://127.0.0.1:${port}/health/ready`);
    expect(ready.status).toBe(503);
    const readyBody = (await ready.json()) as {
      status: string;
      checks: { postgres: string; redis: string; kafka: string };
    };
    expect(readyBody.status).toBe('unavailable');
    expect(readyBody.checks.postgres).toBe('down');
    expect(readyBody.checks.redis).toBe('down');
    expect(readyBody.checks.kafka).toBe('down');

    handle.child.kill('SIGTERM');
    const exit = await waitForExit(handle.child, 8000);
    expect(exit.signal).toBeNull();
    expect(exit.code).toBe(0);
  }, 20_000);

  it('exits 0 on SIGTERM after stdout and stderr pipes are closed', async () => {
    const port = await getFreePort();
    handle = startDistProcess('api.js', isolatedProcessEnv({ PORT: String(port) }));
    await waitForOutput(handle, 'API process listening', 5000);

    handle.child.stdout?.destroy();
    handle.child.stderr?.destroy();
    handle.child.kill('SIGTERM');

    const exit = await waitForExit(handle.child, 5000);
    expect(exit.signal).toBeNull();
    expect(exit.code).toBe(0);
  }, 15_000);
});
