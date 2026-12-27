import { config as loadDotenv } from 'dotenv';
import { z } from 'zod';

const booleanFromEnv = z
  .union([z.boolean(), z.enum(['true', 'false', '1', '0'])])
  .transform((value) => value === true || value === 'true' || value === '1');

const positiveInt = z.coerce.number().int().positive();
/** A blank value would be read as 0. NaN makes it fail, like a blank value of any other number. */
const refuseBlank = (value: unknown): unknown =>
  typeof value === 'string' && value.trim() === '' ? Number.NaN : value;
const nonNegativeInt = z.preprocess(refuseBlank, z.coerce.number().int().nonnegative());
const nonNegativeNumber = z.preprocess(refuseBlank, z.coerce.number().nonnegative());
const positiveIntList = z
  .string()
  .regex(/^\s*[1-9]\d*\s*(,\s*[1-9]\d*\s*)*$/, 'must be whole numbers separated by commas')
  .transform((value) => value.split(',').map(Number));
const positiveNumber = z.coerce.number().positive();

// The messages are fixed, because the value can contain a password.
const postgresUrl = (name: string): z.ZodString =>
  z.string().refine((value) => /^postgres(ql)?:\/\/\S+$/.test(value), {
    message: `${name} must start with postgres:// or postgresql://`,
  });
const KAFKA_BROKER_PATTERN = /^[^\s:/]+:\d{1,5}$|^\[[0-9a-f:]+\]:\d{1,5}$/i;

const JWT_SECRET_MIN_BYTES = 32;
const WEBHOOK_SECRET_MIN_BYTES = 16;
// The last alternative is the value published in the tests.
const PLACEHOLDER_SECRET_PATTERN =
  /^<.*>$|^(replace|change)[-_ ]?(with|me|this)|^test-(webhook|jwt)-secret/i;

export const envSchema = z
  .object({
    NODE_ENV: z.enum(['development', 'test', 'production']),
    PORT: z.coerce.number().int().min(1).max(65535),
    LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace']).default('info'),

    DATABASE_URL: postgresUrl('DATABASE_URL'),
    DIRECT_URL: postgresUrl('DIRECT_URL'),
    REDIS_URL: z.string().refine((value) => /^rediss?:\/\/\S+$/.test(value), {
      message: 'REDIS_URL must start with redis:// or rediss://',
    }),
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
      })
      .refine((brokers) => brokers.every((broker) => KAFKA_BROKER_PATTERN.test(broker)), {
        message: 'KAFKA_BROKERS must be host:port pairs separated by commas',
      }),
    KAFKA_CLIENT_ID: z.string().min(1).default('tomato-backend'),

    JWT_SECRET: z
      .string()
      .refine((value) => Buffer.byteLength(value.trim(), 'utf8') >= JWT_SECRET_MIN_BYTES, {
        message: `JWT_SECRET must be at least ${JWT_SECRET_MIN_BYTES} bytes`,
      }),
    JWT_ISSUER: z.string().min(1).default('tomato-api'),
    JWT_AUDIENCE: z.string().min(1).default('tomato-clients'),
    JWT_TTL_SECONDS: positiveInt.default(3600),

    WEBHOOK_SECRET: z.string().min(1),
    WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS: positiveInt.default(300),

    // In-process flood protection, per client IP and per minute.
    WEBHOOK_RATE_LIMIT_PER_MINUTE: positiveInt.default(1200),
    EVAL_RATE_LIMIT_PER_MINUTE: positiveInt.default(60),
    // Sign-up and login together.
    AUTH_RATE_LIMIT_PER_MINUTE: positiveInt.default(60),
    // Number of trusted reverse proxies in front of the API. 0 ignores X-Forwarded-For.
    TRUST_PROXY_HOPS: nonNegativeInt.default(0),

    EVAL_ACTORS_ENABLED: booleanFromEnv.default(false),
    EVAL_MAX_ACTORS_PER_REQUEST: positiveInt.default(500),
    EVAL_TOKEN_TTL_SECONDS: positiveInt.default(86400),

    // How long a restaurant has to accept a paid order before operations take over.
    RESTAURANT_ACCEPT_TIMEOUT_SECONDS: positiveInt.default(300),

    DISPATCH_RADIUS_KM: positiveNumber.default(5),
    OFFER_TTL_SECONDS: positiveInt.default(30),
    RIDER_OFFLINE_SECONDS: positiveInt.default(60),
    // Waits before the automatic retries after a search that found no rider. After the last one the
    // order goes to operations.
    DISPATCH_RETRY_DELAYS_SECONDS: positiveIntList.default([5, 15, 30, 60, 120]),
    DISPATCH_RIDER_COOLDOWN_SECONDS: positiveInt.default(180),
    // Orders dispatched at once. Each holds one worker database connection while it reserves.
    DISPATCH_CONCURRENCY: positiveInt.default(2),
    // Two waiting orders whose routes fit may go to one rider as a batch. A meal may travel at most
    // this many extra kilometres, in a straight line, because of the other order.
    DISPATCH_BATCHING_ENABLED: booleanFromEnv.default(true),
    DISPATCH_BATCH_MAX_DETOUR_KM: nonNegativeNumber.default(2),
    // Riders are kept for zones with many waiting orders and few free riders. The settings only
    // scale the effect; demand and supply are counted for every dispatch.
    SURGE_ENABLED: booleanFromEnv.default(true),
    SURGE_ZONE_KM: positiveNumber.default(2),
    SURGE_WEIGHT_KM: nonNegativeNumber.default(0.5),
    SURGE_MAX_PENALTY_KM: nonNegativeNumber.default(2),
    SURGE_PRESSURE_TOLERANCE: nonNegativeNumber.default(1),
    // Kafka partitions the tracking relay handles at once. Each uses one connection for one read.
    TRACKING_CONCURRENCY: positiveInt.default(3),
    OFFER_EXPIRY_POLL_MS: positiveInt.default(1500),
    OUTBOX_POLL_MS: positiveInt.default(500),
    OUTBOX_BATCH_SIZE: positiveInt.default(25),
    OUTBOX_LEASE_SECONDS: positiveInt.default(30),
    OUTBOX_MAX_ATTEMPTS: positiveInt.default(10),
    // Fallback database poll when no wake-up arrives.
    WORKER_IDLE_POLL_SECONDS: positiveInt.default(120),
    MAINTENANCE_INTERVAL_SECONDS: positiveInt.default(900),
    CLEANUP_INTERVAL_SECONDS: positiveInt.default(3600),
    // Published outbox events are kept this long. Consumer records are kept for KAFKA_RETENTION_MS
    // longer, so that a repeated event is still recognised.
    OUTBOX_RETENTION_HOURS: positiveInt.default(72),
    DELAY_ASSESSMENT_RETENTION_DAYS: positiveInt.default(90),
    // How long a ping may rely on an earlier account check. 0 checks PostgreSQL on every ping. A
    // deactivated rider can keep sending pings for this long, but never receives offers.
    RIDER_STATUS_CACHE_SECONDS: nonNegativeInt.default(0),

    ETA_AVG_SPEED_KMPH: positiveNumber.default(20),
    ETA_ROAD_FACTOR: positiveNumber.default(1.3),
    ETA_PICKUP_BUFFER_MINUTES: nonNegativeInt.default(3),
    DEFAULT_PREP_MINUTES: positiveInt.default(15),

    AI_ENABLED: booleanFromEnv.default(false),
    AI_PROVIDER: z.string().default('gemini'),
    AI_API_KEY: z.string().default(''),
    // Used when the first key is refused or out of quota.
    AI_API_KEY_2: z.string().default(''),
    AI_BASE_URL: z.string().default(''),
    AI_MODEL: z.string().default(''),
    AI_TIMEOUT_MS: positiveInt.default(7000),
    AI_MAX_CONCURRENCY: positiveInt.default(4),
    AI_MAX_TOOL_CALLS: positiveInt.default(4),
    DELAY_PAYMENT_WAIT_SECONDS: positiveInt.default(300),
    DELAY_DISPATCH_WAIT_SECONDS: positiveInt.default(180),
    DELAY_TRAVEL_TOLERANCE_MINUTES: nonNegativeInt.default(5),
    // Support questions per user and minute.
    SUPPORT_RATE_LIMIT_PER_MINUTE: positiveInt.default(30),
    SSE_HEARTBEAT_SECONDS: positiveInt.default(20),
    API_DB_CONNECTION_LIMIT: positiveInt.default(5),
    WORKER_DB_CONNECTION_LIMIT: positiveInt.default(3),
    API_NODE_MAX_OLD_SPACE_MB: positiveInt.default(384),
    WORKER_NODE_MAX_OLD_SPACE_MB: positiveInt.default(384),
    KAFKA_RETENTION_MS: positiveInt.default(86_400_000),
    KAFKA_RETENTION_BYTES: positiveInt.default(1_073_741_824),
    KAFKA_NUM_PARTITIONS: positiveInt.default(3),
  })
  .superRefine((value, context) => {
    // Published example values must never sign tokens or webhooks outside automated tests.
    // Compose defaults NODE_ENV to development, so this is not limited to production.
    if (value.NODE_ENV === 'test') {
      return;
    }
    if (Buffer.byteLength(value.WEBHOOK_SECRET.trim(), 'utf8') < WEBHOOK_SECRET_MIN_BYTES) {
      context.addIssue({
        code: 'custom',
        path: ['WEBHOOK_SECRET'],
        message: `WEBHOOK_SECRET must be at least ${WEBHOOK_SECRET_MIN_BYTES} bytes`,
      });
    }
    for (const field of ['JWT_SECRET', 'WEBHOOK_SECRET'] as const) {
      if (PLACEHOLDER_SECRET_PATTERN.test(value[field].trim())) {
        context.addIssue({
          code: 'custom',
          path: [field],
          message: `${field} still has its example placeholder value`,
        });
      }
    }
  });

export type Env = z.infer<typeof envSchema>;

export class EnvValidationError extends Error {
  public readonly fields: string[];

  public constructor(fields: string[], hints: string[] = []) {
    const suffix = hints.length > 0 ? ` (${hints.join('; ')})` : '';
    super(`Invalid environment configuration: ${fields.join(', ')}${suffix}`);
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
    // Only this file's own messages are shown; they never contain the rejected value.
    const hints = result.error.issues
      .filter((issue) => issue.code === 'custom')
      .map((issue) => issue.message);
    throw new EnvValidationError(fields, [...new Set(hints)]);
  }
  return result.data;
}

export function loadEnv(source: NodeJS.ProcessEnv = process.env): Env {
  if (source === process.env) {
    loadDotenv({ quiet: true });
  }
  return parseEnv(source);
}
