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
});
