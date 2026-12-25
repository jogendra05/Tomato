import { PrismaClient } from '@prisma/client';
import { Redis } from 'ioredis';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { DOMAIN_EVENT_TOPICS } from '../src/shared/kafka/topics.js';
import {
  createOrderUntil,
  createTempDatabase,
  integrationEnv,
  postPing,
  requireTestEnv,
  seedActors,
  waitFor,
  type TempDatabase,
} from './helpers/integration.js';
import {
  assertDockerAvailable,
  readTopicPartitions,
  startEmptyKafka,
  type KafkaContainer,
} from './helpers/kafka-container.js';
import {
  getFreePort,
  isAlive,
  isolatedProcessEnv,
  startDistProcess,
  waitForExit,
  waitForOutput,
  type ProcessHandle,
} from './helpers/process.js';

const ACTIVE = 'Outbox relay, dispatch, and tracking are active';
const PARTITIONS = 2;

/** G1-01: the first deployment has an empty broker that never auto-creates topics. */
describe('worker on a new Kafka broker', () => {
  let database: TempDatabase;
  let prisma: PrismaClient;
  let redis: Redis;
  let container: KafkaContainer | undefined;
  let workers: ProcessHandle[] = [];

  beforeAll(async () => {
    await assertDockerAvailable();
    database = await createTempDatabase();
    prisma = new PrismaClient({ datasources: { db: { url: database.url } } });
    redis = new Redis(requireTestEnv('TOMATO_TEST_REDIS_URL'));
  }, 60_000);

  afterEach(async () => {
    for (const worker of workers) {
      if (isAlive(worker.child)) {
        worker.child.kill('SIGKILL');
        await waitForExit(worker.child, 5000);
      }
    }
    workers = [];
    await container?.remove();
    container = undefined;
  }, 30_000);

  afterAll(async () => {
    await prisma?.$disconnect();
    redis?.disconnect();
    await database?.drop();
  }, 30_000);

  function startWorker(port: number): ProcessHandle {
    const worker = startDistProcess(
      'worker.js',
      isolatedProcessEnv({
        DATABASE_URL: database.url,
        DIRECT_URL: database.url,
        REDIS_URL: requireTestEnv('TOMATO_TEST_REDIS_URL'),
        KAFKA_BROKERS: `127.0.0.1:${port}`,
        KAFKA_NUM_PARTITIONS: String(PARTITIONS),
      }),
    );
    workers.push(worker);
    return worker;
  }

  async function expectReadyOrderIsOffered(): Promise<void> {
    const env = integrationEnv(database.url);
    const app = createApp({ env, prisma, redis });
    const actors = await seedActors(app);
    const rider = actors.riders[0]!;
    expect((await postPing(app, rider, actors.near)).status).toBe(200);
    const order = await createOrderUntil(app, env, actors, 'READY');

    const offer = await waitFor(
      'the worker to offer the order',
      async () => (await prisma.offer.findFirst({ where: { orderId: order.id } })) ?? undefined,
    );
    expect(offer).toMatchObject({ riderId: rider.id, status: 'PENDING' });
    await waitFor(
      'every due outbox row to be published',
      async () =>
        (await prisma.outboxEvent.count({
          where: { publishedAt: null, availableAt: { lte: new Date() } },
        })) === 0,
    );
    expect(await prisma.outboxEvent.count({ where: { deadLetteredAt: { not: null } } })).toBe(0);
  }

  const expectedTopics = Object.fromEntries(
    DOMAIN_EVENT_TOPICS.map((topic) => [topic, PARTITIONS]),
  );

  it('creates the topics, becomes active and offers a READY order', async () => {
    const port = await getFreePort();
    container = await startEmptyKafka(port);
    expect(await readTopicPartitions(container.kafka)).toEqual({});

    await waitForOutput(startWorker(port), ACTIVE, 30_000);

    expect(DOMAIN_EVENT_TOPICS).toHaveLength(2);
    expect(await readTopicPartitions(container.kafka)).toEqual(expectedTopics);
    await expectReadyOrderIsOffered();
  }, 120_000);

  it('waits for a broker that is down, stops cleanly while waiting, and recovers when it appears', async () => {
    const port = await getFreePort();
    const impatient = startWorker(port);
    const first = startWorker(port);
    const second = startWorker(port);
    for (const worker of [impatient, first, second]) {
      await waitForOutput(worker, 'Kafka topic bootstrap failed; retrying', 20_000);
    }
    impatient.child.kill('SIGTERM');
    expect((await waitForExit(impatient.child, 9000)).code).toBe(0);

    // Two workers then race to create the same topics.
    container = await startEmptyKafka(port);
    await Promise.all([
      waitForOutput(first, ACTIVE, 45_000),
      waitForOutput(second, ACTIVE, 45_000),
    ]);
    expect(await readTopicPartitions(container.kafka)).toEqual(expectedTopics);
    await expectReadyOrderIsOffered();
  }, 150_000);
});
