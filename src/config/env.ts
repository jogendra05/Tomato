import { config as loadDotenv } from 'dotenv';
import { z } from 'zod';

const booleanFromEnv = z
  .union([z.boolean(), z.enum(['true', 'false', '1', '0'])])
  .transform((value) => value === true || value === 'true' || value === '1');

const positiveInt = z.coerce.number().int().positive();
const nonNegativeInt = z.coerce.number().int().nonnegative();
const positiveNumber = z.coerce.number().positive();

export const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']),
  PORT: z.coerce.number().int().min(1).max(65535),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace']).default('info'),

  DATABASE_URL: z.string().min(1),
  DIRECT_URL: z.string().min(1),
  REDIS_URL: z.string().min(1),
  KAFKA_BROKERS: z
    .string()
    .min(1)
    .transform((value) =>
      value
        .split(',')
        .map((broker) => broker.trim())
        .filter((broker) => broker.length > 0),
    )
    .refine((brokers) => brokers.length > 0, {
      message: 'KAFKA_BROKERS must list at least one broker',
    }),
  KAFKA_CLIENT_ID: z.string().min(1).default('tomato-backend'),

  JWT_SECRET: z.string().min(16),
  JWT_ISSUER: z.string().min(1).default('tomato-api'),
  JWT_AUDIENCE: z.string().min(1).default('tomato-clients'),
  JWT_TTL_SECONDS: positiveInt.default(3600),

  WEBHOOK_SECRET: z.string().min(1),
  WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS: positiveInt.default(300),

  EVAL_ACTORS_ENABLED: booleanFromEnv.default(false),
  EVAL_MAX_ACTORS_PER_REQUEST: positiveInt.default(500),
  EVAL_TOKEN_TTL_SECONDS: positiveInt.default(86400),

  DISPATCH_RADIUS_KM: positiveNumber.default(5),
  OFFER_TTL_SECONDS: positiveInt.default(30),
  RIDER_OFFLINE_SECONDS: positiveInt.default(60),
  DISPATCH_RETRY_BASE_SECONDS: positiveInt.default(5),
  DISPATCH_RETRY_MAX_SECONDS: positiveInt.default(60),
  DISPATCH_RIDER_COOLDOWN_SECONDS: positiveInt.default(180),
  DISPATCH_MAX_RAPID_ATTEMPTS: positiveInt.default(8),
  OFFER_EXPIRY_POLL_MS: positiveInt.default(1500),
  OUTBOX_POLL_MS: positiveInt.default(500),
  OUTBOX_BATCH_SIZE: positiveInt.default(25),
  OUTBOX_LEASE_SECONDS: positiveInt.default(30),
  OUTBOX_MAX_ATTEMPTS: positiveInt.default(10),

  ETA_AVG_SPEED_KMPH: positiveNumber.default(20),
  ETA_ROAD_FACTOR: positiveNumber.default(1.3),
  ETA_PICKUP_BUFFER_MINUTES: nonNegativeInt.default(3),
  DEFAULT_PREP_MINUTES: positiveInt.default(15),

  AI_ENABLED: booleanFromEnv.default(false),
  AI_PROVIDER: z.string().default('gemini'),
  AI_API_KEY: z.string().default(''),
  AI_BASE_URL: z.string().default(''),
  AI_MODEL: z.string().default(''),
  AI_TIMEOUT_MS: positiveInt.default(7000),
  AI_MAX_CONCURRENCY: positiveInt.default(4),
  AI_MAX_TOOL_CALLS: positiveInt.default(4),
  DELAY_PAYMENT_WAIT_SECONDS: positiveInt.default(300),
  DELAY_DISPATCH_WAIT_SECONDS: positiveInt.default(180),
  DELAY_TRAVEL_TOLERANCE_MINUTES: nonNegativeInt.default(5),
  SSE_HEARTBEAT_SECONDS: positiveInt.default(20),
  API_DB_CONNECTION_LIMIT: positiveInt.default(5),
  WORKER_DB_CONNECTION_LIMIT: positiveInt.default(3),
  API_NODE_MAX_OLD_SPACE_MB: positiveInt.default(384),
  WORKER_NODE_MAX_OLD_SPACE_MB: positiveInt.default(384),
  KAFKA_RETENTION_MS: positiveInt.default(86_400_000),
  KAFKA_RETENTION_BYTES: positiveInt.default(1_073_741_824),
  KAFKA_NUM_PARTITIONS: positiveInt.default(3),
  KAFKA_AUTO_CREATE_TOPICS: booleanFromEnv.default(false),
  KAFKA_HEAP_OPTS: z.string().default('-Xms512m -Xmx512m'),
});

export type Env = z.infer<typeof envSchema>;

export class EnvValidationError extends Error {
  public readonly fields: string[];

  public constructor(fields: string[]) {
    super(`Invalid environment configuration: ${fields.join(', ')}`);
    this.name = 'EnvValidationError';
    this.fields = fields;
  }
}

export function parseEnv(source: NodeJS.ProcessEnv): Env {
  const result = envSchema.safeParse(source);
  if (!result.success) {
    const fields = [
      ...new Set(
        result.error.issues.map((issue) => {
          const path = issue.path.join('.');
          return path.length > 0 ? path : 'environment';
        }),
      ),
    ];
    throw new EnvValidationError(fields);
  }
  return result.data;
}

export function loadEnv(source: NodeJS.ProcessEnv = process.env): Env {
  if (source === process.env) {
    loadDotenv({ quiet: true });
  }
  return parseEnv(source);
}
