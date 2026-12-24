import type { Prisma, PrismaClient } from '@prisma/client';
import type { Redis } from 'ioredis';
import type { Env } from '../../config/env.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { answerInventsFacts, buildDeterministicAnswer } from './fallback.js';
import { createSupportProvider, type SupportProvider } from './provider.js';
import {
  classifyOrderDelayTool,
  executeSupportTool,
  getOrderSnapshotTool,
  loadSupportOrder,
  type SupportFacts,
  type SupportToolName,
} from './tools.js';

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

let activeSupportCalls = 0;

export function resetSupportConcurrencyForTests(): void {
  activeSupportCalls = 0;
}

export async function askSupport(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  actor: AuthPrincipal;
  orderId: string;
  question: string;
  provider?: SupportProvider;
}): Promise<SupportAskResponse> {
  try {
    await loadSupportOrder(options.prisma, options.actor, options.orderId);
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'support.authorize',
      unavailableMessage: 'Support is temporarily unavailable.',
    });
  }

  if (activeSupportCalls >= options.env.AI_MAX_CONCURRENCY) {
    throw new AppError(429, 'SUPPORT_BUSY', 'Support is busy. Try again shortly.');
  }

  activeSupportCalls += 1;
  const controller = new AbortController();
  const timeout = setTimeout(() => {
    controller.abort();
  }, options.env.AI_TIMEOUT_MS);

  try {
    const toolOptions = {
      prisma: options.prisma,
      redis: options.redis,
      env: options.env,
      actor: options.actor,
      orderId: options.orderId,
    };
    const facts = await getOrderSnapshotTool(toolOptions);
    const delay = await classifyOrderDelayTool(toolOptions);
    await options.prisma.delayAssessment.create({
      data: {
        orderId: options.orderId,
        reasonCode: delay.reason_code,
        evidence: delay.evidence as Prisma.InputJsonValue,
        confidence: delay.confidence,
      },
    });

    const fallback = buildDeterministicAnswer({
      question: options.question,
      facts,
      delay,
    });

    const provider = createSupportProvider(options.env, options.provider);
    let answer = fallback;
    if (provider) {
      try {
        const modelAnswer = await provider.complete({
          question: options.question,
          orderId: options.orderId,
          signal: controller.signal,
          executeTool: async (name: SupportToolName) => await executeSupportTool(name, toolOptions),
        });
        if (modelAnswer.trim().length > 0 && !answerInventsFacts(modelAnswer, facts)) {
          answer = modelAnswer;
        }
      } catch {
        answer = fallback;
      }
    }

    return {
      order_id: options.orderId,
      answer,
      facts: {
        status: facts.status,
        payment_status: facts.payment_status,
        assigned_rider_id: facts.assigned_rider_id,
        rider_location: facts.rider_location,
        last_seen_age_seconds: facts.last_seen_age_seconds,
        location_fresh: facts.location_fresh,
        eta_minutes: facts.eta_minutes,
      },
      delay: {
        reason_code: delay.reason_code,
        summary: delay.summary,
        evidence: delay.evidence,
      },
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'support.ask',
      unavailableMessage: 'Support is temporarily unavailable.',
    });
  } finally {
    clearTimeout(timeout);
    activeSupportCalls = Math.max(0, activeSupportCalls - 1);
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
      orderBy: { assessedAt: 'desc' },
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
