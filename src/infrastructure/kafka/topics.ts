import type { Kafka } from 'kafkajs';
import { DOMAIN_EVENT_TOPICS } from '../../shared/kafka/topics.js';
import { getLogger } from '../../shared/observability/logger.js';

export async function ensureDomainTopics(options: {
  kafka: Kafka;
  partitions: number;
  retentionMs: number;
  retentionBytes: number;
}): Promise<void> {
  const admin = options.kafka.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const missing = DOMAIN_EVENT_TOPICS.filter((topic) => !existing.has(topic));
    if (missing.length === 0) {
      return;
    }

    await admin.createTopics({
      waitForLeaders: true,
      topics: missing.map((topic) => ({
        topic,
        numPartitions: options.partitions,
        replicationFactor: 1,
        configEntries: [
          { name: 'retention.ms', value: String(options.retentionMs) },
          { name: 'retention.bytes', value: String(options.retentionBytes) },
        ],
      })),
    });
    getLogger().info({ topics: missing }, 'Created Kafka domain topics');
  } finally {
    await admin.disconnect();
  }
}
