import type { Response } from 'express';
import type { TrackingSseEvent } from './events.js';

export function writeSseHeaders(res: Response): void {
  res.status(200);
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();
}

export function writeSseEvent(
  res: Response,
  event: string,
  data: unknown,
  id?: string | number | null,
): void {
  if (id !== undefined && id !== null) {
    res.write(`id: ${id}\n`);
  }
  res.write(`event: ${event}\n`);
  res.write(`data: ${JSON.stringify(data)}\n\n`);
}

export function writeSseHeartbeat(res: Response): void {
  res.write(': heartbeat\n\n');
}

export function writeTrackingEvent(res: Response, event: TrackingSseEvent): void {
  if (event.type === 'location') {
    writeSseEvent(res, 'location', event, event.sequence);
    return;
  }
  if (event.type === 'status') {
    writeSseEvent(res, 'status', event, event.sequence);
    return;
  }
  writeSseEvent(res, 'eta', event);
}
