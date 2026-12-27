import pino, { type Logger } from 'pino';

export type { Logger };

let rootLogger: Logger | undefined;

export function createLogger(options?: { level?: string; name?: string }): Logger {
  // Synchronous stdout writes avoid Pino's async on-exit flush, which can hang
  // process.exit when the parent has already closed the stdout/stderr pipes.
  const destination = pino.destination({ dest: 1, sync: true });
  destination.on('error', () => {
    // Logging must not crash or stall the process if stdout is closed.
  });

  return pino(
    {
      name: options?.name ?? 'tomato-backend',
      level: options?.level ?? 'info',
      timestamp: pino.stdTimeFunctions.isoTime,
      redact: {
        paths: [
          'password',
          'secret',
          'token',
          'authorization',
          'jwt',
          'JWT_SECRET',
          'WEBHOOK_SECRET',
          'DATABASE_URL',
          'DIRECT_URL',
          'AI_API_KEY',
          'AI_API_KEY_2',
          'req.headers.authorization',
          'req.headers["x-signature"]',
        ],
        censor: '[redacted]',
      },
    },
    destination,
  );
}

export function getLogger(): Logger {
  if (!rootLogger) {
    rootLogger = createLogger();
  }
  return rootLogger;
}

export function setLogger(logger: Logger): void {
  rootLogger = logger;
}
