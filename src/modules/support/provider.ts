import type { Env } from '../../config/env.js';
import { SUPPORT_TOOL_NAMES, type SupportToolName } from './tools.js';

export type SupportProviderRequest = {
  question: string;
  orderId: string;
  executeTool: (name: SupportToolName) => Promise<unknown>;
  signal: AbortSignal;
};

export type SupportProvider = {
  name: string;
  complete: (request: SupportProviderRequest) => Promise<string>;
};

export function createMockSupportProvider(options?: {
  answer?: string;
  delayMs?: number;
  fail?: boolean;
  toolCalls?: SupportToolName[];
}): SupportProvider {
  return {
    name: 'mock',
    async complete(request) {
      if (options?.delayMs) {
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, options.delayMs);
          request.signal.addEventListener('abort', () => {
            clearTimeout(timer);
            reject(new Error('Support provider timed out'));
          });
        });
      }
      if (request.signal.aborted) {
        throw new Error('Support provider timed out');
      }
      if (options?.fail) {
        throw new Error('Mock support provider failed');
      }
      for (const toolName of options?.toolCalls ?? ['get_order_snapshot', 'classify_order_delay']) {
        await request.executeTool(toolName);
      }
      return options?.answer ?? 'Mock provider answer based on tool results.';
    },
  };
}

type GeminiPart = {
  text?: string;
  functionCall?: { name?: string; args?: Record<string, unknown> };
};

function readGeminiText(payload: unknown): { text: string | null; toolName: string | null } {
  if (typeof payload !== 'object' || payload === null) {
    return { text: null, toolName: null };
  }
  const candidates = (payload as { candidates?: unknown }).candidates;
  if (!Array.isArray(candidates) || candidates.length === 0) {
    return { text: null, toolName: null };
  }
  const content = (candidates[0] as { content?: { parts?: GeminiPart[] } }).content;
  const parts = content?.parts ?? [];
  const functionCall = parts.find((part) => part.functionCall?.name)?.functionCall;
  const text = parts
    .map((part) => part.text)
    .filter((value): value is string => typeof value === 'string' && value.length > 0)
    .join('\n');
  return {
    text: text.length > 0 ? text : null,
    toolName: functionCall?.name ?? null,
  };
}

export function createGeminiSupportProvider(env: Env): SupportProvider {
  return {
    name: 'gemini',
    async complete(request) {
      if (!env.AI_API_KEY) {
        throw new Error('Gemini API key is not configured');
      }
      const model = env.AI_MODEL || 'gemini-2.0-flash';
      const baseUrl = env.AI_BASE_URL || 'https://generativelanguage.googleapis.com/v1beta';
      const url = `${baseUrl.replace(/\/$/, '')}/models/${model}:generateContent`;

      const contents: Array<Record<string, unknown>> = [
        {
          role: 'user',
          parts: [
            {
              text: [
                'You are Tomato support. Use only the provided tools.',
                'Never invent order status, location, or ETA.',
                `The authorized order_id is ${request.orderId}.`,
                `Question: ${request.question}`,
              ].join(' '),
            },
          ],
        },
      ];

      let toolCalls = 0;
      while (toolCalls <= env.AI_MAX_TOOL_CALLS) {
        const response = await fetch(url, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'x-goog-api-key': env.AI_API_KEY,
          },
          body: JSON.stringify({
            contents,
            tools: [
              {
                functionDeclarations: SUPPORT_TOOL_NAMES.map((name) => ({
                  name,
                  description: `Read scoped facts for the authorized order using ${name}.`,
                  parameters: { type: 'OBJECT', properties: {} },
                })),
              },
            ],
          }),
          signal: request.signal,
        });
        if (!response.ok) {
          throw new Error(`Gemini request failed with status ${response.status}`);
        }
        const payload: unknown = await response.json();
        const parsed = readGeminiText(payload);
        if (parsed.toolName) {
          if (!SUPPORT_TOOL_NAMES.includes(parsed.toolName as SupportToolName)) {
            throw new Error('Gemini requested an unsupported tool');
          }
          toolCalls += 1;
          if (toolCalls > env.AI_MAX_TOOL_CALLS) {
            throw new Error('Gemini exceeded the tool-call limit');
          }
          const result = await request.executeTool(parsed.toolName as SupportToolName);
          contents.push({
            role: 'model',
            parts: [{ functionCall: { name: parsed.toolName, args: {} } }],
          });
          contents.push({
            role: 'user',
            parts: [
              {
                functionResponse: {
                  name: parsed.toolName,
                  response: { result },
                },
              },
            ],
          });
          continue;
        }
        if (parsed.text) {
          return parsed.text;
        }
        throw new Error('Gemini returned an empty response');
      }
      throw new Error('Gemini exceeded the tool-call limit');
    },
  };
}

export function createSupportProvider(
  env: Env,
  override?: SupportProvider,
): SupportProvider | null {
  if (override) {
    return override;
  }
  if (!env.AI_ENABLED) {
    return null;
  }
  if (env.AI_PROVIDER === 'mock') {
    return createMockSupportProvider();
  }
  if (env.AI_PROVIDER === 'gemini') {
    return createGeminiSupportProvider(env);
  }
  return null;
}
