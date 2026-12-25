import { rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { getLogger } from '../observability/logger.js';

/** The worker has no HTTP port. docker-compose.yml checks the age of this file instead. */
export const WORKER_HEALTH_FILE = path.join(tmpdir(), 'tomato-worker.alive');
const REFRESH_MS = 10_000;

/** Call once every background job runs, so a worker still waiting for Kafka is not healthy yet. */
export function startWorkerHealthFile(file = WORKER_HEALTH_FILE): { stop: () => void } {
  const refresh = (): void => {
    try {
      writeFileSync(file, new Date().toISOString());
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Worker health file not written');
    }
  };
  refresh();
  const timer = setInterval(refresh, REFRESH_MS);
  timer.unref();
  return {
    stop: () => {
      clearInterval(timer);
      rmSync(file, { force: true });
    },
  };
}
