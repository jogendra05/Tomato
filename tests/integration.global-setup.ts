import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { Kafka, logLevel } from 'kafkajs';

const REQUIRED = [
  'TOMATO_TEST_DATABASE_URL',
  'TOMATO_TEST_REDIS_URL',
  'TOMATO_TEST_KAFKA_BROKERS',
] as const;

async function checkPostgres(url: string): Promise<void> {
  const prisma = new PrismaClient({ datasources: { db: { url } }, log: [] });
  try {
    await prisma.$queryRaw`SELECT 1 FROM orders LIMIT 1`;
  } finally {
    await prisma.$disconnect();
  }
}

async function checkRedis(url: string): Promise<void> {
  const redis = new Redis(url, {
    lazyConnect: true,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  });
  redis.on('error', () => undefined);
  try {
    await redis.connect();
    await redis.ping();
  } finally {
    redis.disconnect();
  }
}

async function checkKafka(brokers: string): Promise<void> {
  const admin = new Kafka({
    brokers: brokers.split(','),
    logLevel: logLevel.NOTHING,
    connectionTimeout: 3000,
    retry: { retries: 1 },
  }).admin();
  try {
    await admin.connect();
    await admin.listTopics();
  } finally {
    await admin.disconnect();
  }
}

export default async function setup(): Promise<void> {
  const missing = REQUIRED.filter((name) => !process.env[name]);
  if (missing.length > 0) {
    throw new Error(
      `Integration tests need real infrastructure. Missing: ${missing.join(', ')}. ` +
        'See "Tests" in README.md, or run "npm run test:unit" for tests that need none.',
    );
  }

  const checks: Array<[string, Promise<void>]> = [
    [
      'PostgreSQL (reachable, with migrations applied)',
      checkPostgres(process.env.TOMATO_TEST_DATABASE_URL ?? ''),
    ],
    ['Redis', checkRedis(process.env.TOMATO_TEST_REDIS_URL ?? '')],
    ['Kafka', checkKafka(process.env.TOMATO_TEST_KAFKA_BROKERS ?? '')],
  ];
  const results = await Promise.allSettled(checks.map(([, check]) => check));
  const failed = checks.filter((_, index) => results[index]?.status === 'rejected');
  if (failed.length > 0) {
    throw new Error(
      `Integration test infrastructure is not usable: ${failed.map(([name]) => name).join(', ')}.`,
    );
  }
}
