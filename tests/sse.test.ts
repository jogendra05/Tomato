import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import net, { type AddressInfo } from 'node:net';
import type { Response } from 'express';
import { describe, expect, it } from 'vitest';
import { endSse } from '../src/modules/tracking/sse.js';

/** Opens a response that a client reads or ignores, with more data than the network buffers hold. */
async function endWithUnreadData(reads: boolean): Promise<number> {
  const server = createServer();
  const requested = once(server, 'request') as Promise<[unknown, ServerResponse]>;
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const client = net.connect((server.address() as AddressInfo).port, '127.0.0.1');
  client.on('error', () => undefined);
  client.write('GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n');
  if (reads) {
    client.resume();
  }
  const [, res] = await requested;
  try {
    res.write(Buffer.alloc(32 * 1024 * 1024));
    const closed = once(res, 'close');
    const started = Date.now();
    endSse(res as Response);
    await closed;
    return Date.now() - started;
  } finally {
    client.destroy();
    server.close();
  }
}

describe('end of a tracking stream', () => {
  it('drops the connection of a client that does not read the rest', async () => {
    const elapsed = await endWithUnreadData(false);
    expect(elapsed).toBeGreaterThan(4500);
    expect(elapsed).toBeLessThan(8000);
  }, 15_000);

  it('lets a client that reads finish at once', async () => {
    expect(await endWithUnreadData(true)).toBeLessThan(4000);
  });
});
