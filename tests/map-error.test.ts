import { describe, expect, it } from 'vitest';
import { AppError } from '../src/shared/errors/app-error.js';
import { isDependencyUnavailable, rethrowMappedError } from '../src/shared/errors/map-error.js';

describe('error mapping', () => {
  it('maps unexpected programming errors to 500 INTERNAL_ERROR', () => {
    expect(() =>
      rethrowMappedError(new Error('unexpected boom'), {
        operation: 'test.unexpected',
        unavailableMessage: 'temporarily unavailable',
      }),
    ).toThrow(AppError);

    try {
      rethrowMappedError(new TypeError('cannot read property'), {
        operation: 'test.unexpected',
        unavailableMessage: 'temporarily unavailable',
      });
    } catch (error: unknown) {
      expect(error).toBeInstanceOf(AppError);
      expect(error).toMatchObject({ statusCode: 500, code: 'INTERNAL_ERROR' });
    }
  });

  it('maps connectivity failures to 503 DEPENDENCY_UNAVAILABLE', () => {
    const refused = Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:1'), {
      code: 'ECONNREFUSED',
    });
    expect(isDependencyUnavailable(refused)).toBe(true);

    try {
      rethrowMappedError(refused, {
        operation: 'test.dependency',
        unavailableMessage: 'temporarily unavailable',
      });
    } catch (error: unknown) {
      expect(error).toMatchObject({ statusCode: 503, code: 'DEPENDENCY_UNAVAILABLE' });
    }
  });

  it('maps integer overflow to 422 rather than 503', () => {
    try {
      rethrowMappedError(
        new Error('Unable to fit integer value into INT4 (32-bit signed integer)'),
        {
          operation: 'test.overflow',
          unavailableMessage: 'temporarily unavailable',
        },
      );
    } catch (error: unknown) {
      expect(error).toMatchObject({ statusCode: 422, code: 'VALIDATION_ERROR' });
    }
  });

  it('rethrows existing AppError values unchanged', () => {
    const original = new AppError(
      409,
      'PAYMENT_REQUIRED',
      'The restaurant cannot accept an unpaid order.',
    );
    expect(() =>
      rethrowMappedError(original, {
        operation: 'test.app-error',
        unavailableMessage: 'temporarily unavailable',
      }),
    ).toThrow(original);
  });
});
