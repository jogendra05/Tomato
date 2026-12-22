import type { Server } from 'node:http';
import { getLogger } from '../observability/logger.js';

export type ShutdownHook = () => Promise<void>;

let shutdownInProgress = false;

export function registerShutdownHooks(options: {
  processName: string;
  server?: Server;
  hooks: ShutdownHook[];
}): void {
  const shutdown = async (signal: string): Promise<void> => {
    if (shutdownInProgress) {
      return;
    }
    shutdownInProgress = true;
    const logger = getLogger();
    logger.info({ process: options.processName, signal }, 'Shutdown signal received');

    let failed = false;

    try {
      if (options.server) {
        const server = options.server;
        await new Promise<void>((resolve, reject) => {
          const timeout = setTimeout(() => {
            server.closeAllConnections();
          }, 5000);
          server.close((error) => {
            clearTimeout(timeout);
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
      logger.error({ err: error, process: options.processName }, 'HTTP server shutdown failed');
    }

    for (const hook of options.hooks) {
      try {
        await hook();
      } catch (error: unknown) {
        failed = true;
        logger.error({ err: error, process: options.processName }, 'Shutdown hook failed');
      }
    }

    if (failed) {
      logger.error({ process: options.processName }, 'Shutdown failed');
      process.exit(1);
    }

    logger.info({ process: options.processName }, 'Shutdown complete');
    process.exit(0);
  };

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });
}
