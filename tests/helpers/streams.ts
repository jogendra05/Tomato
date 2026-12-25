import { createServer, request as httpRequest, type Server } from 'node:http';
import net, { type AddressInfo } from 'node:net';
import type { PrismaClient } from '@prisma/client';
import type { Express } from 'express';
import type { Redis } from 'ioredis';
import { createApp } from '../../src/app.js';
import type { Env } from '../../src/config/env.js';
import type { SupportProvider } from '../../src/modules/support/provider.js';
import { createTrackingHub, type TrackingHub } from '../../src/modules/tracking/hub.js';
import { waitFor } from './integration.js';

const FIRST_PORT = 20_000;
const LAST_PORT = 32_000;

/** A free port below the range the system uses for outgoing connections. */
export async function getLowPort(): Promise<number> {
  for (let attempt = 0; attempt < 50; attempt += 1) {
    const port = FIRST_PORT + Math.floor(Math.random() * (LAST_PORT - FIRST_PORT));
    const free = await new Promise<boolean>((resolve) => {
      const probe = net.createServer();
      probe.once('error', () => resolve(false));
      probe.listen(port, '127.0.0.1', () => probe.close(() => resolve(true)));
    });
    if (free) {
      return port;
    }
  }
  throw new Error('No free port found');
}

export type RunningApi = {
  app: Express;
  hub: TrackingHub;
  server: Server;
  port: number;
  url: string;
  close: () => Promise<void>;
};

/** The API in this process, listening on a real port, as streams need one. */
export async function startApi(options: {
  prisma: PrismaClient;
  redis: Redis;
  env: Env;
  supportProvider?: SupportProvider;
}): Promise<RunningApi> {
  const hub = createTrackingHub(options);
  const app = createApp({ ...options, trackingHub: hub });
  const server = createServer(app);
  const wanted = await getLowPort();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(wanted, '127.0.0.1', resolve);
  });
  const { port } = server.address() as AddressInfo;
  return {
    app,
    hub,
    server,
    port,
    url: `http://127.0.0.1:${port}`,
    close: async () => {
      await hub.close();
      server.closeAllConnections();
      await new Promise((resolve) => {
        server.close(resolve);
      });
    },
  };
}

export type StreamEvent = {
  event: string;
  id: string | null;
  data: {
    status?: string;
    sequence?: number;
    rider_id?: string;
    assigned_rider_id?: string | null;
    eta_minutes?: number | null;
    rider_location?: { lat: number; lng: number } | null;
    [key: string]: unknown;
  };
};

export type TrackingClient = {
  status: number;
  events: StreamEvent[];
  /** The server ended the response. */
  ended: () => boolean;
  ofType: (event: string) => StreamEvent[];
  waitForEvent: (
    description: string,
    matches: (event: StreamEvent) => boolean,
    timeoutMs?: number,
  ) => Promise<StreamEvent>;
  waitForEnd: (timeoutMs?: number) => Promise<void>;
  leave: () => void;
};

/** Opens `GET /api/orders/:id/track` and resolves once the response headers arrived. */
export async function openStream(
  url: string,
  orderId: string,
  token: string,
): Promise<TrackingClient> {
  return await new Promise((resolve, reject) => {
    const events: StreamEvent[] = [];
    let ended = false;
    const request = httpRequest(
      `${url}/api/orders/${orderId}/track`,
      { headers: { Authorization: `Bearer ${token}` }, agent: false },
      (response) => {
        let buffer = '';
        response.setEncoding('utf8');
        response.on('data', (chunk: string) => {
          buffer += chunk;
          const blocks = buffer.split('\n\n');
          buffer = blocks.pop() ?? '';
          for (const block of blocks) {
            const event = /^event: (.*)$/m.exec(block)?.[1];
            const data = /^data: (.*)$/m.exec(block)?.[1];
            if (event && data) {
              events.push({
                event,
                id: /^id: (.*)$/m.exec(block)?.[1] ?? null,
                data: JSON.parse(data) as StreamEvent['data'],
              });
            }
          }
        });
        response.on('end', () => {
          ended = true;
        });
        response.on('error', () => undefined);
        resolve({
          status: response.statusCode ?? 0,
          events,
          ended: () => ended,
          ofType: (event) => events.filter((entry) => entry.event === event),
          waitForEvent: (description, matches, timeoutMs = 5000) =>
            waitFor(description, async () => events.find(matches), timeoutMs),
          waitForEnd: async (timeoutMs = 5000) => {
            await waitFor('the server to end the stream', async () => ended, timeoutMs);
          },
          leave: () => request.destroy(),
        });
      },
    );
    request.on('error', reject);
    request.end();
  });
}
