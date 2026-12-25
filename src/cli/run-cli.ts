import { parseArgs, type ParseArgsConfig } from 'node:util';
import type { z } from 'zod';
import { EnvValidationError } from '../config/env.js';

class UsageError extends Error {}

/** Parses command line options. Returns null after `--help`, when there is nothing left to do. */
export function readCliOptions<T extends z.ZodType>(
  usage: string,
  options: NonNullable<ParseArgsConfig['options']>,
  schema: T,
): z.infer<T> | null {
  let values: Record<string, unknown>;
  try {
    ({ values } = parseArgs({ options: { ...options, help: { type: 'boolean' } } }));
  } catch (error: unknown) {
    throw new UsageError(error instanceof Error ? error.message : 'Invalid arguments');
  }
  if (values.help) {
    console.log(usage);
    return null;
  }
  const parsed = schema.safeParse(values);
  if (!parsed.success) {
    const issue = parsed.error.issues[0];
    throw new UsageError(
      issue?.path.length ? `Invalid value for --${issue.path.join('.')}` : 'Invalid arguments',
    );
  }
  return parsed.data;
}

export function runCli(name: string, usage: string, main: () => Promise<void>): void {
  main().catch((error: unknown) => {
    if (error instanceof UsageError) {
      console.error(`${error.message}\n\n${usage}`);
    } else if (error instanceof EnvValidationError) {
      console.error(error.message);
    } else {
      // Database errors can carry connection details, so only their code is shown.
      const code =
        typeof error === 'object' && error !== null && 'code' in error
          ? ` (${String(error.code)})`
          : '';
      console.error(`${name} failed${code}. Check DATABASE_URL.`);
    }
    process.exitCode = 1;
  });
}
