import { Kafka, logLevel, type KafkaConfig, type logCreator } from 'kafkajs';
import { getLogger } from '../../shared/observability/logger.js';
import { disconnectKafkaProducer } from './producer.js';

export type KafkaAdapter = {
  kafka: Kafka;
  ping: (timeoutMs: number) => Promise<void>;
  disconnect: () => Promise<void>;
};

let kafkaAdapter: KafkaAdapter | undefined;
let kafkaDisconnectPromise: Promise<void> | undefined;

/** Everything needed to locate a failure. KafkaJS may also attach whole requests; those stay out. */
const KAFKA_LOG_FIELDS = [
  'broker',
  'clientId',
  'groupId',
  'topic',
  'partition',
  'offset',
  'error',
  'retryCount',
  'retryTime',
] as const;

function pickLogFields(details: Record<string, unknown>): Record<string, unknown> {
  const picked: Record<string, unknown> = {};
  for (const field of KAFKA_LOG_FIELDS) {
    const value = details[field];
    if (value !== undefined) {
      picked[field] = value instanceof Error ? `${value.name}: ${value.message}` : value;
    }
  }
  return picked;
}

const kafkaLogCreator: logCreator = () => {
  return ({ level, log }) => {
    const logger = getLogger();
    const { message, ...details } = log;
    const payload = pickLogFields(details);
    if (level === logLevel.NOTHING) {
      return;
    }
    if (level === logLevel.ERROR) {
      logger.error(payload, message);
      return;
    }
    if (level === logLevel.WARN) {
      logger.warn(payload, message);
      return;
    }
    logger.debug(payload, message);
  };
};

function toKafkaLogLevel(level: string): logLevel {
  switch (level) {
    case 'fatal':
    case 'error':
      return logLevel.ERROR;
    case 'warn':
      return logLevel.WARN;
    case 'debug':
    case 'trace':
      return logLevel.DEBUG;
    default:
      return logLevel.INFO;
  }
}

export function getKafkaAdapter(options: {
  brokers: string[];
  clientId: string;
  logLevel?: string;
}): KafkaAdapter {
  if (!kafkaAdapter) {
    const kafkaConfig: KafkaConfig = {
      clientId: options.clientId,
      brokers: options.brokers,
      logLevel: toKafkaLogLevel(options.logLevel ?? 'info'),
      logCreator: kafkaLogCreator,
      connectionTimeout: 2000,
      requestTimeout: 2000,
      retry: {
        retries: 1,
      },
    };

    const kafka = new Kafka(kafkaConfig);

    kafkaAdapter = {
      kafka,
      ping: async (timeoutMs: number) => {
        const admin = kafka.admin();
        let timeout: NodeJS.Timeout | undefined;
        try {
          await Promise.race([
            (async () => {
              await admin.connect();
              await admin.listTopics();
            })(),
            new Promise<never>((_, reject) => {
              timeout = setTimeout(() => {
                reject(new Error('Kafka health check timed out'));
              }, timeoutMs);
            }),
          ]);
        } finally {
          if (timeout) {
            clearTimeout(timeout);
          }
          try {
            await admin.disconnect();
          } catch (error: unknown) {
            getLogger().warn({ err: error }, 'Kafka admin disconnect failed after health check');
          }
        }
      },
      disconnect: async () => {
        await disconnectKafkaProducer();
      },
    };
  }

  return kafkaAdapter;
}

export function peekKafkaAdapter(): KafkaAdapter | undefined {
  return kafkaAdapter;
}

export async function disconnectKafka(): Promise<void> {
  if (kafkaDisconnectPromise) {
    await kafkaDisconnectPromise;
    return;
  }
  if (!kafkaAdapter) {
    return;
  }

  const adapter = kafkaAdapter;
  kafkaAdapter = undefined;

  kafkaDisconnectPromise = (async () => {
    try {
      await adapter.disconnect();
    } catch (error: unknown) {
      getLogger().warn({ err: error }, 'Kafka disconnect failed');
    }
  })();

  try {
    await kafkaDisconnectPromise;
  } finally {
    kafkaDisconnectPromise = undefined;
  }
}
