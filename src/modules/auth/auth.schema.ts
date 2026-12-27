import { z } from 'zod';
import { POSTGRES_INT4_MAX } from '../../shared/database/limits.js';
import {
  MAX_LONGITUDE,
  MIN_LONGITUDE,
  REDIS_GEO_MAX_LATITUDE,
  REDIS_GEO_MIN_LATITUDE,
} from '../../shared/geo/coordinates.js';
import { storableText } from '../../shared/validation/text.js';

const DEFAULT_RIDER_CAPACITY = 2;
const PASSWORD_MAX_LENGTH = 200;

/** Any text with one "@" between other text. Nothing checks that the address exists. */
const emailSchema = storableText(
  z
    .string()
    .trim()
    .toLowerCase()
    .max(200)
    .regex(/^[^@]+@[^@]+$/, 'Email must contain one "@".'),
);

const commonFields = {
  email: emailSchema,
  password: z.string().min(6).max(PASSWORD_MAX_LENGTH),
  name: storableText(z.string().trim().min(1).max(100)).optional(),
};

/** ADMIN is missing on purpose: an admin can read the data of everybody. */
export const signupSchema = z.discriminatedUnion('role', [
  z.object({ ...commonFields, role: z.literal('CUSTOMER') }).strict(),
  z
    .object({
      ...commonFields,
      role: z.literal('RESTAURANT'),
      lat: z.number().gte(REDIS_GEO_MIN_LATITUDE).lte(REDIS_GEO_MAX_LATITUDE),
      lng: z.number().gte(MIN_LONGITUDE).lte(MAX_LONGITUDE),
    })
    .strict(),
  z
    .object({
      ...commonFields,
      role: z.literal('RIDER'),
      capacity: z.number().int().positive().max(POSTGRES_INT4_MAX).default(DEFAULT_RIDER_CAPACITY),
    })
    .strict(),
]);

export const loginSchema = z
  .object({
    email: emailSchema,
    password: z.string().min(1).max(PASSWORD_MAX_LENGTH),
  })
  .strict();

export type SignupRequest = z.infer<typeof signupSchema>;
export type LoginRequest = z.infer<typeof loginSchema>;
