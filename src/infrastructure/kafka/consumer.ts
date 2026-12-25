import type { Consumer, ConsumerRunConfig, Kafka, KafkaMessage } from 'kafkajs';
import { isDependencyUnavailable } from '../../shared/errors/map-error.js';
import { InvalidMessageError } from '../../shared/kafka/domain-event.js';
import { DOMAIN_EVENTS_DLQ_TOPIC } from '../../shared/kafka/topics.js';
import { getLogger } from '../../shared/observability/logger.js';
import { publishKafkaMessages } from './producer.js';

// KafkaJS default rebalanceTimeout is 60s. Join must outlast a crash rebalance.
const GROUP_JOIN_TIMEOUT_MS = 70_000;
const RESTART_DELAY_MS = 1000;
const STOP_DURING_RESTART_MS = 2000;
const MAX_MESSAGE_ATTEMPTS = 3;
const MESSAGE_RETRY_DELAY_MS = 200;
const OUTAGE_RETRY_BASE_MS = 1000;
/** Well below the 30s session timeout, because a heartbeat is sent after every wait. */
const OUTAGE_RETRY_MAX_MS = 5000;

type ConsumerOptions = {
  kafka: Kafka;
  groupId: string;
  topic: string;
  /** Partitions handled at once. Messages of one partition always stay in order. */
  concurrency?: number;
} & (
  | { onMessage: (value: string) => Promise<void> }
  | {
      /** Messages of one partition given to `onMessages` together, in order. */
      batchSize: number;
      /** Must be safe to repeat. If it throws, nothing it was given counts as handled. */
      onMessages: (values: string[]) => Promise<void>;
    }
);

type MessageContext = {
  topic: string;
  partition: number;
  heartbeat: () => Promise<void>;
};

async function disconnectQuietly(consumer: Consumer): Promise<void> {
  try {
    await consumer.disconnect();
  } catch (error: unknown) {
    getLogger().warn({ err: error }, 'Kafka consumer disconnect failed');
  }
}

async function wait(ms: number, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  await new Promise<void>((resolve) => {
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener('abort', finish);
      resolve();
    };
    const timer = setTimeout(finish, ms);
    signal.addEventListener('abort', finish);
  });
  signal.throwIfAborted();
}

/** For logs only: finds the trace of a message that may be malformed. */
function readTraceIds(value: string): { event_id?: string; correlation_id?: string } {
  try {
    const parsed = JSON.parse(value) as Record<string, unknown> | null;
    const read = (field: string): string | undefined =>
      typeof parsed?.[field] === 'string' ? parsed[field].slice(0, 64) : undefined;
    return { event_id: read('event_id'), correlation_id: read('correlation_id') };
  } catch {
    return {};
  }
}

/**
 * Returns when the messages may be committed: they were handled, or they were moved to the
 * dead-letter topic because they can never be handled. While a dependency is down it waits, because
 * giving up would lose them; the heartbeat keeps the consumer in its group meanwhile. If several
 * messages fail together, each is tried alone, so one bad message cannot take others with it.
 */
async function processMessages(
  options: ConsumerOptions,
  context: MessageContext,
  messages: KafkaMessage[],
  signal: AbortSignal,
): Promise<void> {
  const { topic, partition, heartbeat } = context;
  const first = messages[0];
  if (!first) {
    return;
  }
  const position = { group_id: options.groupId, topic, partition, offset: first.offset };
  const values = messages
    .map((message) => message.value?.toString('utf8'))
    .filter((value): value is string => Boolean(value));
  if (values.length < messages.length) {
    getLogger().warn(
      { ...position, skipped: messages.length - values.length },
      'Kafka message has no value; skipped',
    );
  }
  const [value] = values;
  if (value === undefined) {
    return;
  }

  let failures = 0;
  let outages = 0;
  for (;;) {
    try {
      await ('onMessages' in options ? options.onMessages(values) : options.onMessage(value));
      return;
    } catch (error: unknown) {
      const details = { err: error, ...position, messages: values.length, ...readTraceIds(value) };
      const invalid = error instanceof InvalidMessageError;
      if (!invalid && isDependencyUnavailable(error)) {
        outages += 1;
        const delayMs = Math.min(OUTAGE_RETRY_MAX_MS, OUTAGE_RETRY_BASE_MS * 2 ** (outages - 1));
        getLogger().error(
          { ...details, outages, retry_in_ms: delayMs },
          'Kafka message waits for an unavailable dependency',
        );
        await wait(delayMs, signal);
        await heartbeat();
        continue;
      }

      if (messages.length > 1) {
        getLogger().warn(details, 'Kafka messages failed together; trying each alone');
        for (const message of messages) {
          signal.throwIfAborted();
          await processMessages(options, context, [message], signal);
          await heartbeat();
        }
        return;
      }

      failures += 1;
      if (!invalid && failures < MAX_MESSAGE_ATTEMPTS) {
        getLogger().warn({ ...details, failures }, 'Kafka message failed; retrying');
        await wait(MESSAGE_RETRY_DELAY_MS * failures, signal);
        continue;
      }

      // If this fails too, the offset is not committed and the message is delivered again.
      await publishKafkaMessages({
        kafka: options.kafka,
        topic: DOMAIN_EVENTS_DLQ_TOPIC,
        messages: [
          {
            key: first.key?.toString('utf8') ?? null,
            value,
            headers: {
              'x-consumer-group': options.groupId,
              'x-original-topic': topic,
              'x-original-partition': String(partition),
              'x-original-offset': first.offset,
              'x-error': error instanceof Error ? error.name : 'UnknownError',
            },
          },
        ],
      });
      getLogger().error({ ...details, failures }, 'Kafka message moved to the dead-letter topic');
      return;
    }
  }
}

function nextOffset(message: KafkaMessage): string {
  return (BigInt(message.offset) + 1n).toString();
}

function messageHandler(
  consumer: Consumer,
  options: ConsumerOptions,
  signal: AbortSignal,
): Pick<ConsumerRunConfig, 'eachMessage' | 'eachBatch' | 'eachBatchAutoResolve'> {
  if (!('onMessages' in options)) {
    return {
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        await processMessages(options, { topic, partition, heartbeat }, [message], signal);
        await consumer.commitOffsets([{ topic, partition, offset: nextOffset(message) }]);
      },
    };
  }
  const { batchSize } = options;
  return {
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
      const { topic, partition, messages } = batch;
      for (let start = 0; start < messages.length; start += batchSize) {
        if (!isRunning() || isStale()) {
          return;
        }
        const chunk = messages.slice(start, start + batchSize);
        const last = chunk.at(-1);
        if (!last) {
          return;
        }
        await processMessages(options, { topic, partition, heartbeat }, chunk, signal);
        resolveOffset(last.offset);
        await consumer.commitOffsets([{ topic, partition, offset: nextOffset(last) }]);
        await heartbeat();
      }
    },
  };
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
      partitionsConsumedConcurrently: options.concurrency ?? 1,
      ...messageHandler(consumer, options, signal),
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
