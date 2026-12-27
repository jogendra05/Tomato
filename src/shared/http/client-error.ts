import { randomUUID } from 'node:crypto';
import type { Server } from 'node:http';
import type { Socket } from 'node:net';

const ERRORS = {
  HPE_HEADER_OVERFLOW: [431, 'Request Header Fields Too Large', 'HEADERS_TOO_LARGE'],
  ERR_HTTP_REQUEST_TIMEOUT: [408, 'Request Timeout', 'REQUEST_TIMEOUT'],
} as const;

/** Requests that Node.js cannot parse never reach Express. They get the usual error body too. */
export function answerUnreadableRequests(server: Server): void {
  const answering = new WeakSet<Socket>();
  server.prependListener('request', (req, res) => {
    answering.add(req.socket);
    res.on('close', () => answering.delete(req.socket));
  });
  server.on('clientError', (error: NodeJS.ErrnoException, socket: Socket) => {
    // Written into a half-sent answer, the text would corrupt it.
    if (error.code === 'ECONNRESET' || !socket.writable || answering.has(socket)) {
      socket.destroy();
      return;
    }
    const [status, reason, code] = ERRORS[error.code as keyof typeof ERRORS] ?? [
      400,
      'Bad Request',
      'BAD_REQUEST',
    ];
    const requestId = randomUUID();
    const body = JSON.stringify({
      error: { code, message: 'The request could not be read.', details: [] },
      request_id: requestId,
    });
    socket.end(
      `HTTP/1.1 ${status} ${reason}\r\nContent-Type: application/json; charset=utf-8\r\n` +
        `Content-Length: ${Buffer.byteLength(body)}\r\nX-Request-Id: ${requestId}\r\n` +
        `Connection: close\r\n\r\n${body}`,
    );
  });
}
