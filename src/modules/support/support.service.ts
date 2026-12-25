import { randomUUID } from 'node:crypto';
import type { PrismaClient } from '@prisma/client';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { getLogger } from '../../shared/observability/logger.js';
import { buildDeterministicAnswer, renderModelAnswer } from './answer.js';
import type { DelayClassification } from './delay.js';
import { SupportProviderError, type SupportProvider } from './provider.js';
import {
  executeSupportTool,
  readSupportReport,
  type SupportFacts,
  type SupportToolOptions,
} from './tools.js';

/** The same finding about an order is stored once in this time, however often someone asks. */
const REPEATED_ASSESSMENT_MINUTES = 10;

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

async function storeAssessment(
  prisma: PrismaClient,
  orderId: string,
  delay: DelayClassification,
): Promise<void> {
  await prisma.$executeRaw`
    INSERT INTO delay_assessments (id, order_id, reason_code, evidence, confidence)
    SELECT ${randomUUID()}::uuid, ${orderId}::uuid, ${delay.reason_code}::"DelayReasonCode",
      ${JSON.stringify(delay.evidence)}::jsonb, ${delay.confidence}
    WHERE NOT EXISTS (
      SELECT 1 FROM delay_assessments
      WHERE order_id = ${orderId}::uuid
        AND reason_code = ${delay.reason_code}::"DelayReasonCode"
        AND assessed_at > NOW() - (${REPEATED_ASSESSMENT_MINUTES} * INTERVAL '1 minute')
    )
  `;
}

/** The model's text, or null if it failed for any reason. Never throws. */
async function askModel(
  provider: SupportProvider,
  question: string,
  tools: SupportToolOptions,
): Promise<string | null> {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), tools.env.AI_TIMEOUT_MS);
  const started = Date.now();
  try {
    return await provider.complete({
      question,
      signal: controller.signal,
      executeTool: async (name) => await executeSupportTool(name, tools),
    });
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
    return null;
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
    if (provider) {
      if (activeModelCalls >= options.env.AI_MAX_CONCURRENCY) {
        throw new AppError(429, 'SUPPORT_BUSY', 'Support is busy. Try again shortly.');
      }
      activeModelCalls += 1;
      try {
        modelText = await askModel(provider, question, options);
      } finally {
        activeModelCalls = Math.max(0, activeModelCalls - 1);
      }
      // The order may have moved on while the model was thinking.
      report = await readSupportReport(options);
    }
    await storeAssessment(options.prisma, orderId, report.delay);

    let answer = modelText === null ? null : renderModelAnswer(modelText, report);
    if (modelText !== null && answer === null) {
      getLogger().warn(
        { provider: provider?.name, model: options.env.AI_MODEL },
        'Support model stated facts itself; using the fixed answer',
      );
    }
    answer ??= buildDeterministicAnswer(question, report);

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

export async function listDelayAssessments(options: {
  prisma: PrismaClient;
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
