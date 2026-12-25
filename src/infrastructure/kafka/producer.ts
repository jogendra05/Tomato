import type { Kafka, Producer } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';
import { isRecordRefused } from './publish-error.js';

let producer: Producer | undefined;
let connectPromise: Promise<Producer> | undefined;

export async function getKafkaProducer(kafka: Kafka): Promise<Producer> {
  if (producer) {
    return producer;
  }
  if (!connectPromise) {
    const next = kafka.producer({
      allowAutoTopicCreation: false,
      idempotent: false,
    });
    connectPromise = next
      .connect()
      .then(() => {
        producer = next;
        return next;
      })
      .catch((error: unknown) => {
        connectPromise = undefined;
        throw error;
      });
  }
  return await connectPromise;
}

export async function disconnectKafkaProducer(): Promise<void> {
  const current = producer;
  producer = undefined;
  connectPromise = undefined;
  if (!current) {
    return;
  }
  try {
    await current.disconnect();
  } catch (error: unknown) {
    getLogger().warn({ err: error }, 'Kafka producer disconnect failed');
  }
}

export type KafkaMessage = { key: string | null; value: string; headers?: Record<string, string> };

/** Resolves only after Kafka acknowledged every message. A failure may have sent some of them. */
export async function publishKafkaMessages(options: {
  kafka: Kafka;
  topic: string;
  messages: KafkaMessage[];
}): Promise<void> {
  const active = await getKafkaProducer(options.kafka);
  try {
    await active.send({ topic: options.topic, acks: -1, messages: options.messages });
  } catch (error: unknown) {
    // KafkaJS can keep a dead connection and wait minutes for it, for example when the broker froze
    // while connecting. The next publish starts with a new producer instead.
    if (!isRecordRefused(error) && producer === active) {
      // Not awaited: closing a dead connection can be slow, and it logs its own failure.
      void disconnectKafkaProducer();
    }
    throw error;
  }
}
