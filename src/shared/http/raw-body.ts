import type { Request } from 'express';

declare module 'express-serve-static-core' {
  interface Request {
    rawBody?: Buffer;
  }
}

export function captureRawBody(req: Request, _res: unknown, buf: Buffer): void {
  req.rawBody = Buffer.from(buf);
}
