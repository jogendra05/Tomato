import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { promisify } from 'node:util';
import { Kafka, logLevel } from 'kafkajs';
import { waitFor } from './integration.js';

const run = promisify(execFile);
const KAFKA_IMAGE = 'apache/kafka:3.9.1';

export async function assertDockerAvailable(): Promise<void> {
  try {
    await run('docker', ['info', '--format', '{{.ServerVersion}}'], { timeout: 15_000 });
  } catch (error: unknown) {
    throw new Error('This test starts its own Kafka broker and needs a working docker CLI.', {
      cause: error,
    });
  }
}

export type KafkaContainer = {
  broker: string;
  kafka: Kafka;
  /** Freezes the broker: connections stay open but nothing answers, until `resume`. */
  pause: () => Promise<void>;
  resume: () => Promise<void>;
  remove: () => Promise<void>;
};

/** Starts an empty broker with topic auto-creation off, as in docker-compose.yml. */
export async function startEmptyKafka(port: number): Promise<KafkaContainer> {
  const name = `tomato-test-kafka-${randomUUID().slice(0, 12)}`;
  const broker = `127.0.0.1:${port}`;
  const remove = async (): Promise<void> => {
    await run('docker', ['rm', '-f', '-v', name]).catch(() => undefined);
  };
  const settings = {
    KAFKA_NODE_ID: '1',
    KAFKA_PROCESS_ROLES: 'broker,controller',
    KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093',
    KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://${broker}`,
    KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
    KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
    KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
    KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
    KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
    KAFKA_HEAP_OPTS: '-Xms256m -Xmx512m',
  };
  const kafka = new Kafka({
    brokers: [broker],
    logLevel: logLevel.NOTHING,
    connectionTimeout: 1000,
    retry: { retries: 0 },
  });

  try {
    await run('docker', [
      'run',
      '-d',
      '--rm',
      '--name',
      name,
      '--memory',
      '1g',
      '-p',
      `${broker}:9092`,
      ...Object.entries(settings).flatMap(([key, value]) => ['-e', `${key}=${value}`]),
      KAFKA_IMAGE,
    ]);
    await waitFor(
      'the Kafka container to answer',
      async () => {
        const admin = kafka.admin();
        try {
          await admin.connect();
          await admin.listTopics();
          return true;
        } catch {
          return false;
        } finally {
          await admin.disconnect().catch(() => undefined);
        }
      },
      60_000,
    );
  } catch (error: unknown) {
    await remove();
    throw error;
  }
  return {
    broker,
    kafka,
    pause: async () => {
      await run('docker', ['pause', name]);
    },
    resume: async () => {
      await run('docker', ['unpause', name]);
    },
    remove,
  };
}

export async function readTopicPartitions(kafka: Kafka): Promise<Record<string, number>> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const topics = (await admin.listTopics()).filter((topic) => !topic.startsWith('__'));
    if (topics.length === 0) {
      return {};
    }
    const metadata = await admin.fetchTopicMetadata({ topics });
    return Object.fromEntries(
      metadata.topics.map((topic) => [topic.name, topic.partitions.length]),
    );
  } finally {
    await admin.disconnect();
  }
}
