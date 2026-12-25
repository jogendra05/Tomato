import type { Consumer, Kafka } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';

// KafkaJS default rebalanceTimeout is 60s. Join must outlast a crash rebalance.
const GROUP_JOIN_TIMEOUT_MS = 70_000;
const RESTART_DELAY_MS = 1000;
const STOP_DURING_RESTART_MS = 2000;

type ConsumerOptions = {
  kafka: Kafka;
  groupId: string;
  topic: string;
  onMessage: (value: string) => Promise<void>;
};

async function disconnectQuietly(consumer: Consumer): Promise<void> {
  try {
    await consumer.disconnect();
  } catch (error: unknown) {
    getLogger().warn({ err: error }, 'Kafka consumer disconnect failed');
  }
}

/**
 * Runs one consumer until it joins its group. KafkaJS restarts itself after most crashes, but
 * gives up on errors it calls non-retriable, such as a broker whose group coordinator is not
 * ready yet. Before the join that rejects at once; after it, `onStopped` is called.
 */
async function joinGroup(
  consumer: Consumer,
  options: ConsumerOptions,
  signal: AbortSignal,
  onStopped: () => void,
): Promise<void> {
  let joinTimeout: NodeJS.Timeout | undefined;
  let hasJoined = false;
  let onAbort = (): void => undefined;
  const joined = new Promise<void>((resolve, reject) => {
    joinTimeout = setTimeout(() => {
      reject(new Error('Kafka consumer did not join the group before timeout'));
    }, GROUP_JOIN_TIMEOUT_MS);
    consumer.on(consumer.events.GROUP_JOIN, () => {
      hasJoined = true;
      resolve();
    });
    consumer.on(consumer.events.CRASH, ({ payload }) => {
      if (payload.restart) {
        return;
      }
      if (hasJoined) {
        onStopped();
        return;
      }
      reject(payload.error);
    });
    onAbort = (): void => {
      reject(new Error('Kafka consumer was stopped before it joined the group'));
    };
    signal.addEventListener('abort', onAbort);
  });
  // This can reject while consumer.run() is still starting. Attach a handler immediately so
  // Node does not treat that rejection as unhandled and kill the worker.
  void joined.catch(() => undefined);

  try {
    await consumer.connect();
    await consumer.subscribe({ topic: options.topic, fromBeginning: true });
    // stop() may have disconnected this consumer while it was still connecting.
    signal.throwIfAborted();
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value?.toString('utf8');
        if (value) {
          await options.onMessage(value);
        }
        await consumer.commitOffsets([
          { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
        ]);
      },
    });
    await joined;
  } catch (error: unknown) {
    await disconnectQuietly(consumer);
    throw error;
  } finally {
    clearTimeout(joinTimeout);
    // The signal outlives this attempt; a leftover listener would keep its consumer in memory.
    signal.removeEventListener('abort', onAbort);
  }
}

/** Resolves once the consumer has joined. Afterwards it is replaced whenever KafkaJS gives up. */
export async function startKafkaConsumer(
  options: ConsumerOptions,
): Promise<{ stop: () => Promise<void> }> {
  const shutdown = new AbortController();
  let restartTimer: NodeJS.Timeout | undefined;
  let restarting: Promise<void> | undefined;
  let consumer = options.kafka.consumer({ groupId: options.groupId });

  const restart = async (): Promise<void> => {
    consumer = options.kafka.consumer({ groupId: options.groupId });
    try {
      await joinGroup(consumer, options, shutdown.signal, scheduleRestart);
      getLogger().info({ group_id: options.groupId }, 'Kafka consumer restarted');
    } catch (error: unknown) {
      if (!shutdown.signal.aborted) {
        getLogger().error({ err: error, group_id: options.groupId }, 'Kafka restart failed');
        scheduleRestart();
      }
    }
  };

  const scheduleRestart = (): void => {
    if (shutdown.signal.aborted) {
      return;
    }
    getLogger().error({ group_id: options.groupId }, 'Kafka consumer stopped; restarting');
    restartTimer = setTimeout(() => {
      restarting = restart().finally(() => {
        restarting = undefined;
      });
    }, RESTART_DELAY_MS);
  };

  await joinGroup(consumer, options, shutdown.signal, scheduleRestart);

  return {
    stop: async () => {
      shutdown.abort();
      clearTimeout(restartTimer);
      if (!restarting) {
        await disconnectQuietly(consumer);
        return;
      }
      // KafkaJS cannot abort a pending join, which can last a whole rebalance. Nothing is being
      // processed yet, so do not hold up shutdown; joinGroup disconnects if the join completes.
      let timeout: NodeJS.Timeout | undefined;
      await Promise.race([
        Promise.all([disconnectQuietly(consumer), restarting]),
        new Promise<void>((resolve) => {
          timeout = setTimeout(resolve, STOP_DURING_RESTART_MS);
        }),
      ]);
      clearTimeout(timeout);
    },
  };
}
