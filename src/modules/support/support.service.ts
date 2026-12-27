import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { getLogger } from '../../shared/observability/logger.js';
import { buildDeterministicAnswer, renderModelAnswer } from './answer.js';
import type { DelayClassification } from './delay.js';
import { isKeyFailure, SupportProviderError, type SupportProvider } from './provider.js';
import {
  executeSupportTool,
  findLateOrders,
  readSupportReport,
  type SupportFacts,
  type SupportToolOptions,
} from './tools.js';

/** The same finding about an order is stored once in this time, however often someone asks. */
const REPEATED_ASSESSMENT_MINUTES = 10;

const ASSISTANT_UNAVAILABLE =
  'Our AI assistant is not available right now, so here are the latest details of your order.';

export type SupportAskResponse = {
  order_id: string;
  answer: string;
  facts: SupportFacts;
  delay: {
    reason_code: string;
    summary: string;
    evidence: string[];
  };
};

let activeModelCalls = 0;

export function resetSupportConcurrencyForTests(): void {
  activeModelCalls = 0;
}

/** The order a customer means who asks without naming one. */
export async function findLatestOrderId(
  prisma: PrismaClient,
  actor: AuthPrincipal,
): Promise<string> {
  if (actor.role === 'CUSTOMER') {
    const order = await prisma.order
      .findFirst({
        where: { customerId: actor.userId },
        orderBy: { createdAt: 'desc' },
        select: { id: true },
      })
      .catch((error: unknown) =>
        rethrowMappedError(error, {
          operation: 'support.latest_order',
          unavailableMessage: 'Support is temporarily unavailable.',
        }),
      );
    if (order) {
      return order.id;
    }
  }
  throw new AppError(404, 'NOT_FOUND', 'No order was found. Send order_id.');
}

async function storeAssessments(
  prisma: PrismaClient,
  assessments: Array<{ orderId: string; delay: DelayClassification }>,
): Promise<void> {
  if (assessments.length === 0) {
    return;
  }
  const rows = assessments.map(({ orderId, delay }) => ({
    id: randomUUID(),
    order_id: orderId,
    reason_code: delay.reason_code,
    evidence: delay.evidence,
    confidence: delay.confidence,
  }));
  await prisma.$executeRaw`
    INSERT INTO delay_assessments (id, order_id, reason_code, evidence, confidence)
    SELECT found.id, found.order_id, found.reason_code::"DelayReasonCode", found.evidence,
      found.confidence
    FROM jsonb_to_recordset(${JSON.stringify(rows)}::jsonb) AS found(
      id uuid, order_id uuid, reason_code text, evidence jsonb, confidence double precision
    )
    WHERE NOT EXISTS (
      SELECT 1 FROM delay_assessments known
      WHERE known.order_id = found.order_id
        AND known.reason_code = found.reason_code::"DelayReasonCode"
        AND known.assessed_at > NOW() - (${REPEATED_ASSESSMENT_MINUTES} * INTERVAL '1 minute')
    )
  `;
}

type ModelReply = { text: string | null; noKeyWorks: boolean };

/** The model's text, or null if it failed for any reason. Never throws. */
async function askModel(
  provider: SupportProvider,
  question: string,
  tools: SupportToolOptions,
): Promise<ModelReply> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), tools.env.AI_TIMEOUT_MS);
  const started = Date.now();
  try {
    const text = await provider.complete({
      question,
      signal: controller.signal,
      executeTool: async (name) => await executeSupportTool(name, tools),
    });
    return { text, noKeyWorks: false };
  } catch (error: unknown) {
    getLogger().warn(
      {
        provider: provider.name,
        model: tools.env.AI_MODEL,
        failure: controller.signal.aborted
          ? 'timeout'
          : error instanceof SupportProviderError
            ? error.kind
            : 'unexpected',
        // Other errors are named only, because their text could repeat the request.
        detail:
          error instanceof SupportProviderError
            ? error.detail
            : error instanceof Error
              ? error.name
              : 'unknown',
        duration_ms: Date.now() - started,
      },
      'Support model failed; using the fixed answer',
    );
    return { text: null, noKeyWorks: isKeyFailure(error) };
  } finally {
    clearTimeout(timeout);
  }
}

export async function askSupport(
  options: SupportToolOptions & { question: string; provider: SupportProvider | null },
): Promise<SupportAskResponse> {
  const { orderId, question, provider } = options;
  try {
    let report = await readSupportReport(options);
    let modelText: string | null = null;
    let noKeyWorks = false;
    if (provider) {
      if (activeModelCalls >= options.env.AI_MAX_CONCURRENCY) {
        throw new AppError(429, 'SUPPORT_BUSY', 'Support is busy. Try again shortly.');
      }
      activeModelCalls += 1;
      try {
        ({ text: modelText, noKeyWorks } = await askModel(provider, question, options));
      } finally {
        activeModelCalls = Math.max(0, activeModelCalls - 1);
      }
      // The order may have moved on while the model was thinking.
      report = await readSupportReport(options);
    }
    await storeAssessments(options.prisma, [{ orderId, delay: report.delay }]);

    let answer = modelText === null ? null : renderModelAnswer(modelText, report);
    if (modelText !== null && answer === null) {
      getLogger().warn(
        { provider: provider?.name, model: options.env.AI_MODEL },
        'Support model stated facts itself; using the fixed answer',
      );
    }
    answer ??= buildDeterministicAnswer(question, report);
    if (noKeyWorks) {
      answer = `${ASSISTANT_UNAVAILABLE} ${answer}`;
    }

    return {
      order_id: orderId,
      answer,
      facts: report.facts,
      delay: {
        reason_code: report.delay.reason_code,
        summary: report.delay.summary,
        evidence: report.delay.evidence,
      },
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'support.ask',
      unavailableMessage: 'Support is temporarily unavailable.',
    });
  }
}

/**
 * Records the open orders that are late right now, so that operations see them without anyone asking
 * support first. The list is still useful without this, so a failure is only logged.
 */
async function recordLateOrders(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
}): Promise<void> {
  try {
    await storeAssessments(options.prisma, await findLateOrders(options));
  } catch (error: unknown) {
    getLogger().warn({ err: error }, 'Could not record late orders');
  }
}

export async function listDelayAssessments(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  reasonCode?: string;
  from?: Date;
  to?: Date;
  page: number;
  pageSize: number;
}): Promise<{
  items: Array<{
    id: string;
    order_id: string;
    reason_code: string;
    evidence: unknown;
    confidence: number;
    assessed_at: string;
  }>;
  page: number;
  page_size: number;
}> {
  try {
    // Only for the first page: new rows would move the others while someone reads on.
    if (options.page === 1) {
      await recordLateOrders(options);
    }
    const items = await options.prisma.delayAssessment.findMany({
      where: {
        reasonCode: options.reasonCode as never,
        assessedAt: {
          gte: options.from,
          lte: options.to,
        },
      },
      // The ID decides between equal times, so no row moves from one page to another.
      orderBy: [{ assessedAt: 'desc' }, { id: 'desc' }],
      skip: (options.page - 1) * options.pageSize,
      take: options.pageSize,
    });
    return {
      items: items.map((item) => ({
        id: item.id,
        order_id: item.orderId,
        reason_code: item.reasonCode,
        evidence: item.evidence,
        confidence: item.confidence,
        assessed_at: item.assessedAt.toISOString(),
      })),
      page: options.page,
      page_size: options.pageSize,
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'ops.delays.list',
      unavailableMessage: 'Delay assessments are temporarily unavailable.',
    });
  }
}
