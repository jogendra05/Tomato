import type { Consumer, Kafka } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';

export async function startKafkaConsumer(options: {
  kafka: Kafka;
  groupId: string;
  topic: string;
  onMessage: (value: string) => Promise<void>;
}): Promise<{ stop: () => Promise<void> }> {
  const consumer: Consumer = options.kafka.consumer({ groupId: options.groupId });
  await consumer.connect();
  await consumer.subscribe({ topic: options.topic, fromBeginning: true });

  const joined = new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error('Kafka consumer did not join the group before timeout'));
    }, 10_000);
    consumer.on(consumer.events.GROUP_JOIN, () => {
      clearTimeout(timeout);
      resolve();
    });
  });

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value?.toString('utf8');
      if (!value) {
        await consumer.commitOffsets([
          { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
        ]);
        return;
      }
      await options.onMessage(value);
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
  await joined;

  return {
    stop: async () => {
      try {
        await consumer.disconnect();
      } catch (error: unknown) {
        getLogger().warn({ err: error }, 'Kafka consumer disconnect failed');
      }
    },
  };
}
