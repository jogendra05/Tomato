import type { Kafka, Producer } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';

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

export async function publishKafkaMessage(options: {
  kafka: Kafka;
  topic: string;
  key: string;
  value: string;
}): Promise<void> {
  const active = await getKafkaProducer(options.kafka);
  await active.send({
    topic: options.topic,
    acks: -1,
    messages: [{ key: options.key, value: options.value }],
  });
}
