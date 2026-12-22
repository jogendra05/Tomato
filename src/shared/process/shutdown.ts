import type { Server } from 'node:http';
import { getLogger } from '../observability/logger.js';

export type ShutdownHook = () => Promise<void>;

export function registerShutdownHooks(options: {
  processName: string;
  server?: Server;
  hooks: ShutdownHook[];
}): void {
  let shuttingDown = false;

  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    const logger = getLogger();
    logger.info({ process: options.processName, signal }, 'Shutdown signal received');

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

      for (const hook of options.hooks) {
        await hook();
      }

      logger.info({ process: options.processName }, 'Shutdown complete');
      process.exit(0);
    } catch (error: unknown) {
      logger.error({ err: error, process: options.processName }, 'Shutdown failed');
      process.exit(1);
    }
  };

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });
  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });
}
