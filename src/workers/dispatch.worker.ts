import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Kafka } from 'kafkajs';
import type { Env } from '../config/env.js';
import { startKafkaConsumer } from '../infrastructure/kafka/consumer.js';
import {
  deferDispatch,
  DISPATCH_CONSUMER_NAME,
  handleDispatchRequested,
} from '../modules/dispatch/dispatch.service.js';
import {
  ACCEPTANCE_DEADLINE_EVENT,
  expireAcceptance,
} from '../modules/orders/acceptance-deadline.js';
import { isDependencyUnavailable } from '../shared/errors/map-error.js';
import { runWithEventContext } from '../shared/http/request-context.js';
import { parseDomainEvent } from '../shared/kafka/domain-event.js';
import { DOMAIN_EVENTS_TOPIC } from '../shared/kafka/topics.js';
import { getLogger } from '../shared/observability/logger.js';

export { DISPATCH_CONSUMER_NAME };

export async function startDispatchConsumer(options: {
  prisma: PrismaClient;
  redis: Redis;
  kafka: Kafka;
  env: Env;
  /** Called after each handled request: it may have written an offer or a delayed retry. */
  onDispatched?: () => void;
}): Promise<{ stop: () => Promise<void> }> {
  return await startKafkaConsumer({
    kafka: options.kafka,
    groupId: DISPATCH_CONSUMER_NAME,
    topic: DOMAIN_EVENTS_TOPIC,
    concurrency: options.env.DISPATCH_CONCURRENCY,
    onMessage: async (value) => {
      const { envelope, orderId } = parseDomainEvent(value);
      const trace = { correlationId: envelope.correlation_id, causationId: envelope.event_id };
      if (envelope.event_type === ACCEPTANCE_DEADLINE_EVENT) {
        const expired = await runWithEventContext(trace, () =>
          expireAcceptance(options.prisma, orderId),
        );
        if (expired) {
          options.onDispatched?.();
        }
        return;
      }
      if (envelope.event_type !== 'dispatch.requested') {
        return;
      }

      const request = {
        prisma: options.prisma,
        redis: options.redis,
        env: options.env,
        orderId,
        eventId: envelope.event_id,
        retryAt:
          typeof envelope.payload.retry_at === 'string' ? envelope.payload.retry_at : undefined,
        early: envelope.payload.early === true,
      };
      await runWithEventContext(trace, async () => {
        try {
          await handleDispatchRequested(request);
        } catch (error: unknown) {
          getLogger().error(
            { err: error, order_id: orderId, event_id: envelope.event_id },
            'Dispatch attempt failed; will retry later',
          );
          try {
            // A durable retry frees the partition, so one bad order cannot hold up the others.
            // An outage says nothing about the order, so it does not use up a retry.
            await deferDispatch({ ...request, countAttempt: !isDependencyUnavailable(error) });
          } catch (deferError: unknown) {
            getLogger().error({ err: deferError, order_id: orderId }, 'Dispatch retry not saved');
            throw error;
          }
        }
      });
      options.onDispatched?.();
    },
  });
}
