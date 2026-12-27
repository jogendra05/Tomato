import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { Prisma, type PrismaClient } from '@prisma/client';
import type { Env } from '../../config/env.js';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { storableText, uuidText } from '../../shared/validation/text.js';
import { startAcceptanceDeadline } from '../orders/acceptance-deadline.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { z } from 'zod';

const SHA256_HEX_LENGTH = 64;

/** Unknown fields are ignored: payment providers add new ones, such as a currency. */
export const webhookSchema = z.object({
  id: storableText(z.string().min(1).max(200)),
  type: z.literal('payment.succeeded'),
  data: z.object({
    order_id: uuidText(),
    amount: z.number().int().nonnegative(),
  }),
});

function parseSignatureHeader(headerValue: string | undefined): {
  timestamp: number;
  signatures: string[];
} {
  if (!headerValue) {
    throw new AppError(400, 'MALFORMED_SIGNATURE', 'Payment signature header is missing.');
  }

  let timestamp = Number.NaN;
  // A sender that changes its secret signs with the old and the new one for a while.
  const signatures: string[] = [];
  for (const part of headerValue.split(',')) {
    const [key, ...rest] = part.trim().split('=');
    const value = rest.join('=');
    if (key === 't') {
      timestamp = Number(value);
    } else if (key === 'v1') {
      signatures.push(value.toLowerCase());
    }
  }
  if (
    !Number.isInteger(timestamp) ||
    signatures.length === 0 ||
    !signatures.every((signature) => /^[0-9a-f]+$/.test(signature))
  ) {
    throw new AppError(400, 'MALFORMED_SIGNATURE', 'Payment signature header is invalid.');
  }
  return { timestamp, signatures };
}

export function verifyWebhookSignature(options: {
  headerValue: string | undefined;
  rawBody: Buffer;
  secret: string;
  toleranceSeconds: number;
  nowSeconds?: number;
}): void {
  const { timestamp, signatures } = parseSignatureHeader(options.headerValue);
  const nowSeconds = options.nowSeconds ?? Math.floor(Date.now() / 1000);
  if (Math.abs(nowSeconds - timestamp) > options.toleranceSeconds) {
    throw new AppError(401, 'UNAUTHORIZED', 'Payment signature timestamp is outside tolerance.');
  }

  const expected = createHmac('sha256', options.secret)
    .update(`${timestamp}.`)
    .update(options.rawBody)
    .digest();
  // Buffer.from(hex) silently drops a trailing nibble, so check the text length, not the bytes.
  const valid = signatures.some(
    (signature) =>
      signature.length === SHA256_HEX_LENGTH &&
      timingSafeEqual(Buffer.from(signature, 'hex'), expected),
  );
  if (!valid) {
    throw new AppError(401, 'UNAUTHORIZED', 'Payment signature is invalid.');
  }
}

export async function processPaymentWebhook(
  prisma: PrismaClient,
  env: Env,
  rawBody: Buffer,
  signatureHeader: string | undefined,
): Promise<{ received: true }> {
  verifyWebhookSignature({
    headerValue: signatureHeader,
    rawBody,
    secret: env.WEBHOOK_SECRET,
    toleranceSeconds: env.WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS,
  });

  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(rawBody.toString('utf8')) as unknown;
  } catch {
    throw new AppError(400, 'MALFORMED_JSON', 'Request body is not valid JSON.');
  }
  const event = webhookSchema.parse(parsedJson);
  const payloadHash = createHash('sha256').update(rawBody).digest('hex');

  try {
    await prisma.$transaction(async (tx) => {
      try {
        await tx.paymentWebhookEvent.create({
          data: {
            eventId: event.id,
            payloadHash,
            result: 'PROCESSED',
          },
        });
      } catch (error: unknown) {
        if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
          throw new AppError(409, 'WEBHOOK_REPLAYED', 'This payment event was already processed.');
        }
        throw error;
      }

      const locked = await tx.$queryRaw<Array<{ id: string }>>`
        SELECT id FROM orders WHERE id = ${event.data.order_id}::uuid FOR UPDATE
      `;
      if (locked.length === 0) {
        throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
      }

      const order = await tx.order.findUniqueOrThrow({
        where: { id: event.data.order_id },
        include: { payment: true },
      });

      if (event.data.amount !== order.totalPaise) {
        throw new AppError(
          409,
          'AMOUNT_MISMATCH',
          'Payment amount does not match the order total.',
        );
      }

      if (order.paymentStatus !== 'SUCCEEDED') {
        await tx.order.update({
          where: { id: order.id },
          data: {
            paymentStatus: 'SUCCEEDED',
            refundRequired: order.status === 'CANCELLED' ? true : order.refundRequired,
            acceptDeadlineAt:
              order.status === 'PLACED'
                ? await startAcceptanceDeadline(tx, order.id, env.RESTAURANT_ACCEPT_TIMEOUT_SECONDS)
                : undefined,
          },
        });
        await tx.payment.update({
          where: { orderId: order.id },
          data: { status: 'SUCCEEDED' },
        });
        await insertOrderEvent(tx, {
          orderId: order.id,
          eventType: 'payment.succeeded',
          payload: { payment_status: 'SUCCEEDED', amount: event.data.amount },
        });
        await insertOutboxEvent(tx, {
          aggregateId: order.id,
          eventType: 'payment.succeeded',
          payload: { order_id: order.id, amount: event.data.amount },
        });
      }
    }, INTERACTIVE_TRANSACTION_OPTIONS);
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'payment.webhook',
      unavailableMessage: 'Payment processing is temporarily unavailable.',
    });
  }

  return { received: true };
}
