import type { Server } from 'node:http';
import { getLogger } from '../observability/logger.js';

export type ShutdownHook = () => Promise<void>;

const SHUTDOWN_WATCHDOG_MS = 8000;

let shutdownInProgress = false;
let stdioGuardsInstalled = false;

function ignoreStdioError(error: NodeJS.ErrnoException): void {
  if (
    error.code === 'EPIPE' ||
    error.code === 'ECONNRESET' ||
    error.code === 'ERR_STREAM_DESTROYED'
  ) {
    return;
  }
}

function installStdioGuards(): void {
  if (stdioGuardsInstalled) {
    return;
  }
  stdioGuardsInstalled = true;
  process.stdout.on('error', ignoreStdioError);
  process.stderr.on('error', ignoreStdioError);
}

function safeLog(level: 'info' | 'error', payload: object, message: string): void {
  try {
    getLogger()[level](payload, message);
  } catch {
    // Shutdown must continue even if logging fails.
  }
}

function forceExit(code: number): void {
  try {
    process.exit(code);
  } catch {
    process.kill(process.pid, 'SIGKILL');
  }
}

export function registerShutdownHooks(options: {
  processName: string;
  server?: Server;
  /** Ends work that would otherwise keep connections open for ever. */
  beforeServerClose?: () => Promise<void>;
  hooks: ShutdownHook[];
}): void {
  installStdioGuards();

  const shutdown = async (signal: string): Promise<void> => {
    if (shutdownInProgress) {
      return;
    }
    shutdownInProgress = true;

    const watchdog = setTimeout(() => {
      forceExit(1);
      process.kill(process.pid, 'SIGKILL');
    }, SHUTDOWN_WATCHDOG_MS);

    let failed = false;
    safeLog('info', { process: options.processName, signal }, 'Shutdown signal received');

    try {
      await options.beforeServerClose?.();
    } catch (error: unknown) {
      failed = true;
      safeLog('error', { err: error, process: options.processName }, 'Shutdown hook failed');
    }

    try {
      if (options.server) {
        const server = options.server;
        await new Promise<void>((resolve, reject) => {
          const timeout = setTimeout(() => {
            server.closeAllConnections();
          }, 5000);
          // A connection that has just finished its last response is idle only from then on.
          const idle = setInterval(() => server.closeIdleConnections(), 50);
          server.close((error) => {
            clearTimeout(timeout);
            clearInterval(idle);
            if (error) {
              reject(error);
              return;
            }
            resolve();
          });
          server.closeIdleConnections();
        });
      }
    } catch (error: unknown) {
      failed = true;
      safeLog('error', { err: error, process: options.processName }, 'HTTP server shutdown failed');
    }

    for (const hook of options.hooks) {
      try {
        await hook();
      } catch (error: unknown) {
        failed = true;
        safeLog('error', { err: error, process: options.processName }, 'Shutdown hook failed');
      }
    }

    clearTimeout(watchdog);

    if (failed) {
      safeLog('error', { process: options.processName }, 'Shutdown failed');
      forceExit(1);
      return;
    }

    safeLog('info', { process: options.processName }, 'Shutdown complete');
    forceExit(0);
  };

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });
}
