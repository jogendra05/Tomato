export const VALID_ENV: NodeJS.ProcessEnv = {
  NODE_ENV: 'test',
  PORT: '3000',
  DATABASE_URL: 'postgres://user:pass@localhost:5432/tomato',
  DIRECT_URL: 'postgres://user:pass@localhost:5432/tomato',
  REDIS_URL: 'redis://localhost:6379',
  KAFKA_BROKERS: 'localhost:9092',
  JWT_SECRET: 'test-jwt-secret-16',
  WEBHOOK_SECRET: 'test-webhook-secret',
};

export function envWithout(keys: string[]): NodeJS.ProcessEnv {
  const source: NodeJS.ProcessEnv = { ...VALID_ENV };
  for (const key of keys) {
    delete source[key];
  }
  return source;
}
