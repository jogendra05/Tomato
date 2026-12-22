import pino, { type Logger } from 'pino';

export type { Logger };

let rootLogger: Logger | undefined;

export function createLogger(options?: { level?: string; name?: string }): Logger {
  return pino({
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
        'req.headers.authorization',
        'req.headers["x-signature"]',
      ],
      censor: '[redacted]',
    },
  });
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
