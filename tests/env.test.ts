import { describe, expect, it } from 'vitest';
import { EnvValidationError, parseEnv } from '../src/config/env.js';
import { envWithout, VALID_ENV } from './helpers/valid-env.js';

describe('env validation', () => {
  it('parses a valid environment', () => {
    const env = parseEnv(VALID_ENV);

    expect(env.NODE_ENV).toBe('test');
    expect(env.PORT).toBe(3000);
    expect(env.DATABASE_URL).toBe(VALID_ENV.DATABASE_URL);
    expect(env.JWT_SECRET).toBe(VALID_ENV.JWT_SECRET);
    expect(env.WEBHOOK_SECRET).toBe(VALID_ENV.WEBHOOK_SECRET);
    expect(env.KAFKA_BROKERS).toEqual(['localhost:9092']);
  });

  it('fails when DATABASE_URL is missing', () => {
    expect(() => parseEnv(envWithout(['DATABASE_URL']))).toThrow(EnvValidationError);
    try {
      parseEnv(envWithout(['DATABASE_URL']));
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(EnvValidationError);
      expect((error as EnvValidationError).fields).toContain('DATABASE_URL');
      expect((error as EnvValidationError).message).toContain('DATABASE_URL');
    }
  });

  it('fails when JWT_SECRET is missing', () => {
    expect(() => parseEnv(envWithout(['JWT_SECRET']))).toThrow(EnvValidationError);
    try {
      parseEnv(envWithout(['JWT_SECRET']));
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(EnvValidationError);
      expect((error as EnvValidationError).fields).toContain('JWT_SECRET');
      expect((error as EnvValidationError).message).toContain('JWT_SECRET');
    }
  });

  it('fails when WEBHOOK_SECRET is missing', () => {
    expect(() => parseEnv(envWithout(['WEBHOOK_SECRET']))).toThrow(EnvValidationError);
    try {
      parseEnv(envWithout(['WEBHOOK_SECRET']));
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(EnvValidationError);
      expect((error as EnvValidationError).fields).toContain('WEBHOOK_SECRET');
      expect((error as EnvValidationError).message).toContain('WEBHOOK_SECRET');
    }
  });

  it('fails when PORT is invalid', () => {
    expect(() => parseEnv({ ...VALID_ENV, PORT: 'not-a-port' })).toThrow(EnvValidationError);
    expect(() => parseEnv({ ...VALID_ENV, PORT: '0' })).toThrow(EnvValidationError);
    expect(() => parseEnv({ ...VALID_ENV, PORT: '70000' })).toThrow(EnvValidationError);

    try {
      parseEnv({ ...VALID_ENV, PORT: 'not-a-port' });
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(EnvValidationError);
      expect((error as EnvValidationError).fields).toContain('PORT');
      expect((error as EnvValidationError).message).toContain('PORT');
    }
  });

  it('defaults EVAL_ACTORS_ENABLED to false when omitted', () => {
    const env = parseEnv(envWithout(['EVAL_ACTORS_ENABLED']));
    expect(env.EVAL_ACTORS_ENABLED).toBe(false);
  });

  it('lists field names in the error and does not include secret values', () => {
    const leakedJwt = 'super-secret-jwt-value';
    const leakedWebhook = 'super-secret-webhook-value';
    const leakedDb = 'postgres://leaked-user:leaked-password@db.example/tomato';

    try {
      parseEnv({
        ...VALID_ENV,
        JWT_SECRET: 'short',
        WEBHOOK_SECRET: leakedWebhook,
        DATABASE_URL: leakedDb,
        PORT: leakedJwt,
      });
      throw new Error('expected env validation to fail');
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(EnvValidationError);
      const validationError = error as EnvValidationError;
      expect(validationError.fields).toEqual(expect.arrayContaining(['JWT_SECRET', 'PORT']));
      expect(validationError.message).toContain('JWT_SECRET');
      expect(validationError.message).toContain('PORT');
      expect(validationError.message).not.toContain('short');
      expect(validationError.message).not.toContain(leakedJwt);
      expect(validationError.message).not.toContain(leakedWebhook);
      expect(validationError.message).not.toContain(leakedDb);
      expect(validationError.message).not.toContain('leaked-password');
    }
  });
});
