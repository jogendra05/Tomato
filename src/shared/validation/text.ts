import { z } from 'zod';

/** PostgreSQL text cannot hold NUL, and a lone surrogate has no UTF-8 encoding. */
const UNSTORABLE_TEXT = /\0|\p{Surrogate}/u;

export function storableText(schema: z.ZodString): z.ZodString {
  return schema.refine((value) => !UNSTORABLE_TEXT.test(value), {
    message: 'Text contains unsupported characters.',
  });
}

/** PostgreSQL returns UUIDs in lower case, and IDs are compared as text. */
export function uuidText(): z.ZodString {
  return z.string().uuid().toLowerCase();
}
