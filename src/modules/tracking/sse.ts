import type { Response } from 'express';
import { getLogger } from '../../shared/observability/logger.js';
import type { TrackingSseEvent } from './events.js';

/** A client that stops reading is dropped at this point. It gets a new snapshot when it returns. */
const MAX_UNREAD_BYTES = 256 * 1024;
const FLUSH_TIMEOUT_MS = 5000;

export function writeSseHeaders(res: Response): void {
  res.status(200);
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();
}

/** Ends the stream, and drops the connection if the client does not read the rest in time. */
export function endSse(res: Response): void {
  if (res.writableEnded || res.destroyed) {
    return;
  }
  const timer = setTimeout(() => res.destroy(), FLUSH_TIMEOUT_MS);
  res.on('close', () => clearTimeout(timer));
  res.end();
}

function write(res: Response, text: string): void {
  if (res.writableEnded || res.destroyed) {
    return;
  }
  if (res.writableLength > MAX_UNREAD_BYTES) {
    getLogger().warn({ unread_bytes: res.writableLength }, 'Tracking client reads too slowly');
    res.destroy();
    return;
  }
  res.write(text);
}

export function writeSseEvent(
  res: Response,
  event: string,
  data: unknown,
  id?: string | number | null,
): void {
  const idLine = id !== undefined && id !== null ? `id: ${id}\n` : '';
  write(res, `${idLine}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

export function writeSseHeartbeat(res: Response): void {
  write(res, ': heartbeat\n\n');
}

export function writeTrackingEvent(res: Response, event: TrackingSseEvent): void {
  writeSseEvent(res, event.type, event, event.type === 'eta' ? undefined : event.sequence);
}
