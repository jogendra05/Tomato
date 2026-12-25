import type { OfferStatus, Order, Prisma, PrismaClient } from '@prisma/client';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { assertActiveAccount } from '../../shared/auth/account.js';
import { AppError } from '../../shared/errors/app-error.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { releaseOfferReservation } from './release.js';

export type RiderOfferList = {
  offers: Array<{ offer_id: string; order_id: string }>;
};

export async function listRiderOffers(
  prisma: PrismaClient,
  riderId: string,
): Promise<RiderOfferList> {
  try {
    const offers = await prisma.$queryRaw<Array<{ id: string; order_id: string }>>`
      SELECT id, order_id
      FROM offers
      WHERE rider_id = ${riderId}::uuid
        AND status = 'PENDING'
        AND expires_at > clock_timestamp()
      ORDER BY created_at ASC
    `;
    return {
      offers: offers.map((offer) => ({
        offer_id: offer.id,
        order_id: offer.order_id,
      })),
    };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.list',
      unavailableMessage: 'Offer listing is temporarily unavailable.',
    });
  }
}

type LockedOffer = {
  id: string;
  orderId: string;
  riderId: string;
  status: OfferStatus;
  reservationReleasedAt: Date | null;
  /** Still pending, unexpired and holding its reservation. */
  live: boolean;
};
type LockedOrder = Pick<Order, 'status' | 'paymentStatus' | 'assignedRiderId'>;

/** Locks Order → Rider → Offer for an offer that belongs to this rider. */
async function lockRiderOffer(
  tx: Prisma.TransactionClient,
  offerId: string,
  riderId: string,
): Promise<{ order: LockedOrder; offer: LockedOffer }> {
  const preview = await tx.offer.findUnique({
    where: { id: offerId },
    select: { orderId: true, riderId: true },
  });
  if (!preview || preview.riderId !== riderId) {
    throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
  }

  const orders = await tx.$queryRaw<LockedOrder[]>`
    SELECT status::text AS status, payment_status::text AS "paymentStatus",
      assigned_rider_id AS "assignedRiderId"
    FROM orders WHERE id = ${preview.orderId}::uuid FOR UPDATE
  `;
  await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  // Expiry is compared with the current time. NOW() is when the transaction began, which can be
  // long before the locks above were granted. This lock itself never waits, because whoever
  // changes an offer holds the order lock.
  const offers = await tx.$queryRaw<LockedOffer[]>`
    SELECT id, order_id AS "orderId", rider_id AS "riderId", status::text AS status,
      reservation_released_at AS "reservationReleasedAt",
      (status = 'PENDING' AND expires_at > clock_timestamp()
        AND reservation_released_at IS NULL) AS live
    FROM offers WHERE id = ${offerId}::uuid FOR UPDATE
  `;
  const order = orders[0];
  const offer = offers[0];
  if (!order || !offer) {
    throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
  }
  return { order, offer };
}

export async function acceptRiderOffer(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
): Promise<{ order_id: string; offer_id: string; status: 'ASSIGNED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    return await withTransactionRetry('rider.offers.accept', () =>
      prisma.$transaction(async (tx) => {
        const { order, offer } = await lockRiderOffer(tx, offerId, riderId);

        if (offer.status === 'ACCEPTED' && order.assignedRiderId === riderId) {
          return { order_id: offer.orderId, offer_id: offer.id, status: 'ASSIGNED' as const };
        }

        if (
          !offer.live ||
          order.status !== 'READY' ||
          order.paymentStatus !== 'SUCCEEDED' ||
          order.assignedRiderId
        ) {
          throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
        }

        await tx.offer.update({
          where: { id: offer.id },
          data: { status: 'ACCEPTED', acceptedAt: new Date() },
        });
        await tx.order.update({
          where: { id: offer.orderId },
          data: {
            assignedRiderId: riderId,
            dispatchStatus: 'ASSIGNED',
            // If this rider drops out, the search for the next one gets all its retries.
            dispatchAttemptCount: 0,
          },
        });
        await insertOrderEvent(tx, {
          orderId: offer.orderId,
          eventType: 'dispatch.offer_accepted',
          payload: { offer_id: offer.id, rider_id: riderId },
        });
        await insertOutboxEvent(tx, {
          aggregateId: offer.orderId,
          eventType: 'dispatch.offer_accepted',
          payload: { order_id: offer.orderId, offer_id: offer.id, rider_id: riderId },
        });
        return { order_id: offer.orderId, offer_id: offer.id, status: 'ASSIGNED' as const };
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.accept',
      unavailableMessage: 'Offer acceptance is temporarily unavailable.',
    });
  }
}

export async function rejectRiderOffer(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
): Promise<{ offer_id: string; status: 'REJECTED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    return await withTransactionRetry('rider.offers.reject', () =>
      prisma.$transaction(async (tx) => {
        const { offer } = await lockRiderOffer(tx, offerId, riderId);
        if (offer.status === 'REJECTED') {
          return { offer_id: offer.id, status: 'REJECTED' as const };
        }

        if (!offer.live) {
          throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
        }

        await releaseOfferReservation(tx, offer, 'REJECTED');
        await insertOrderEvent(tx, {
          orderId: offer.orderId,
          eventType: 'dispatch.offer_rejected',
          payload: { offer_id: offer.id, rider_id: riderId },
        });
        await insertOutboxEvent(tx, {
          aggregateId: offer.orderId,
          eventType: 'dispatch.requested',
          payload: { order_id: offer.orderId },
        });
        return { offer_id: offer.id, status: 'REJECTED' as const };
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.reject',
      unavailableMessage: 'Offer rejection is temporarily unavailable.',
    });
  }
}
