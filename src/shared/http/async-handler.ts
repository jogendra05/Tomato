import type { NextFunction, Request, RequestHandler, Response } from 'express';
import { REQUEST_DEADLINE_MS } from '../../config/constants.js';
import { AppError } from '../errors/app-error.js';

type AsyncRouteHandler = (
  req: Request,
  res: Response,
  next: NextFunction,
) => Promise<unknown> | unknown;

/**
 * Passes failures on, and answers 503 if the handler has not finished in time. The handler cannot be
 * stopped, so whatever it does after that is ignored.
 */
export function asyncHandler(
  handler: AsyncRouteHandler,
  deadlineMs = REQUEST_DEADLINE_MS,
): RequestHandler {
  return (req, res, next) => {
    let expired = false;
    const deadline = setTimeout(() => {
      if (res.headersSent) {
        return;
      }
      expired = true;
      next(new AppError(503, 'DEPENDENCY_UNAVAILABLE', 'The request took too long. Try again.'));
    }, deadlineMs);
    Promise.resolve()
      .then(() => handler(req, res, next))
      .catch((error: unknown) => {
        if (!expired) {
          next(error);
        }
      })
      .finally(() => clearTimeout(deadline));
  };
}
