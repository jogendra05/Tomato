import type { NextFunction, Request, Response } from 'express';
import { AppError } from '../errors/app-error.js';
import { readBearerToken, verifyAccessToken, type JwtConfig } from './jwt.js';
import type { AuthRole } from './types.js';

export function authenticate(config: JwtConfig) {
  return async (req: Request, _res: Response, next: NextFunction): Promise<void> => {
    try {
      const token = readBearerToken(req.header('authorization'));
      req.auth = await verifyAccessToken(token, config);
      next();
    } catch (error: unknown) {
      next(error);
    }
  };
}

export function requireRole(...roles: AuthRole[]) {
  return (req: Request, _res: Response, next: NextFunction): void => {
    if (!req.auth) {
      next(new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.'));
      return;
    }

    if (!roles.includes(req.auth.role)) {
      next(new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.'));
      return;
    }

    next();
  };
}

export function requireSelf(paramName: string) {
  return (req: Request, _res: Response, next: NextFunction): void => {
    if (!req.auth) {
      next(new AppError(401, 'UNAUTHORIZED', 'Authentication token is missing.'));
      return;
    }

    const resourceId = req.params[paramName];
    if (typeof resourceId !== 'string' || resourceId !== req.auth.userId) {
      next(new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.'));
      return;
    }

    next();
  };
}
