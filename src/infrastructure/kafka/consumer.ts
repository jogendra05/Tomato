import type { Consumer, Kafka } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';

// KafkaJS default rebalanceTimeout is 60s. Join must outlast a crash rebalance.
const GROUP_JOIN_TIMEOUT_MS = 70_000;

export async function startKafkaConsumer(options: {
  kafka: Kafka;
  groupId: string;
  topic: string;
  onMessage: (value: string) => Promise<void>;
}): Promise<{ stop: () => Promise<void> }> {
  const consumer: Consumer = options.kafka.consumer({ groupId: options.groupId });
  await consumer.connect();
  await consumer.subscribe({ topic: options.topic, fromBeginning: true });

  let joinTimeout: NodeJS.Timeout | undefined;
  let joinedSettled = false;
  const joined = new Promise<void>((resolve, reject) => {
    joinTimeout = setTimeout(() => {
      if (!joinedSettled) {
        joinedSettled = true;
        reject(new Error('Kafka consumer did not join the group before timeout'));
      }
    }, GROUP_JOIN_TIMEOUT_MS);
    consumer.on(consumer.events.GROUP_JOIN, () => {
      if (joinedSettled) {
        return;
      }
      joinedSettled = true;
      if (joinTimeout) {
        clearTimeout(joinTimeout);
      }
      resolve();
    });
  });
  // The timeout can fire while consumer.run() is still starting. Attach a handler
  // immediately so Node does not treat that rejection as unhandled and kill the worker.
  void joined.catch(() => undefined);

  try {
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
  } catch (error: unknown) {
    if (joinTimeout) {
      clearTimeout(joinTimeout);
    }
    try {
      await consumer.disconnect();
    } catch (disconnectError: unknown) {
      getLogger().warn(
        { err: disconnectError },
        'Kafka consumer disconnect failed after join error',
      );
    }
    throw error;
  }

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
