import { createHmac } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { verifyWebhookSignature } from '../src/modules/payments/webhook.service.js';

const secret = 'test-webhook-secret';
const rawBody = Buffer.from(
  '{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"11111111-1111-4111-8111-111111111111","amount":19900}}',
);

function sign(timestamp: number, body: Buffer = rawBody): string {
  const digest = createHmac('sha256', secret).update(`${timestamp}.`).update(body).digest('hex');
  return `t=${timestamp},v1=${digest}`;
}

describe('payment webhook signature', () => {
  it('accepts a valid signature over the exact raw body', () => {
    const timestamp = Math.floor(Date.now() / 1000);
    expect(() =>
      verifyWebhookSignature({
        headerValue: sign(timestamp),
        rawBody,
        secret,
        toleranceSeconds: 300,
        nowSeconds: timestamp,
      }),
    ).not.toThrow();
  });

  it('rejects a signature computed from a different body', () => {
    const timestamp = Math.floor(Date.now() / 1000);
    expect(() =>
      verifyWebhookSignature({
        headerValue: sign(timestamp),
        rawBody: Buffer.from('{"id":"evt_other"}'),
        secret,
        toleranceSeconds: 300,
        nowSeconds: timestamp,
      }),
    ).toThrowError(/invalid/i);
  });

  it('rejects a stale timestamp', () => {
    const timestamp = Math.floor(Date.now() / 1000) - 1000;
    expect(() =>
      verifyWebhookSignature({
        headerValue: sign(timestamp),
        rawBody,
        secret,
        toleranceSeconds: 300,
      }),
    ).toThrowError(/tolerance/i);
  });

  it('rejects a missing signature header', () => {
    expect(() =>
      verifyWebhookSignature({
        headerValue: undefined,
        rawBody,
        secret,
        toleranceSeconds: 300,
      }),
    ).toThrowError(/missing/i);
  });

  it('rejects a signature computed over re-serialized JSON rather than the raw body', () => {
    const timestamp = Math.floor(Date.now() / 1000);
    const prettyBody = Buffer.from(
      '{\n  "id": "evt_1",\n  "type": "payment.succeeded",\n  "data": { "order_id": "11111111-1111-4111-8111-111111111111", "amount": 19900 }\n}',
    );
    expect(() =>
      verifyWebhookSignature({
        headerValue: sign(timestamp, prettyBody),
        rawBody,
        secret,
        toleranceSeconds: 300,
        nowSeconds: timestamp,
      }),
    ).toThrowError(/invalid/i);
  });

  const verify = (headerValue: string, nowSeconds: number) => () => {
    verifyWebhookSignature({ headerValue, rawBody, secret, toleranceSeconds: 300, nowSeconds });
  };

  it.each([63, 65, 66, 128])('rejects a correct signature resized to %i hex characters', (size) => {
    const timestamp = Math.floor(Date.now() / 1000);
    const header = sign(timestamp);
    const prefix = header.length - 64;
    const digest = header.slice(prefix);
    for (const padded of [digest.repeat(2), `${digest}${'0'.repeat(64)}`]) {
      expect(verify(header.slice(0, prefix) + padded.slice(0, size), timestamp)).toThrowError(
        expect.objectContaining({ statusCode: 401, code: 'UNAUTHORIZED' }) as Error,
      );
    }
  });

  it('rejects non-hex text of the right length and accepts uppercase hex', () => {
    const timestamp = Math.floor(Date.now() / 1000);
    const [time, signature] = sign(timestamp).split(',v1=') as [string, string];
    for (const bad of [`${signature.slice(0, 63)}g`, `${signature.slice(0, 62)}\u00e9`, '']) {
      expect(verify(`${time},v1=${bad}`, timestamp)).toThrowError(
        expect.objectContaining({ statusCode: 400, code: 'MALFORMED_SIGNATURE' }) as Error,
      );
    }
    expect(verify(`${time},v1=${signature.toUpperCase()}`, timestamp)).not.toThrow();
  });

  it('accepts one valid signature among several, in any order', () => {
    const timestamp = Math.floor(Date.now() / 1000);
    const [time, good] = sign(timestamp).split(',') as [string, string];
    const other = `v1=${'0'.repeat(64)}`;
    expect(verify(`${time},${good},${other}`, timestamp)).not.toThrow();
    expect(verify(`${time},${other},${good}`, timestamp)).not.toThrow();
    expect(verify(`${time},${other},${other}`, timestamp)).toThrowError(/invalid/i);
  });
});
