import type { PrismaClient } from '@prisma/client';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { assertActiveAccount } from '../../shared/auth/account.js';
import { AppError } from '../../shared/errors/app-error.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { lockOffer, type LockedOffer } from './offer-lock.js';
import { releaseOfferReservation } from './release.js';

export type RiderOfferList = {
  offers: Array<{ offer_id: string; order_id: string }>;
};

/** Offers the rider can still answer. The offers of a batch are answered one by one. */
export async function listRiderOffers(
  prisma: PrismaClient,
  riderId: string,
): Promise<RiderOfferList> {
  try {
    const offers = await prisma.$queryRaw<Array<{ id: string; order_id: string }>>`
      SELECT o.id, o.order_id
      FROM offers o
      WHERE o.rider_id = ${riderId}::uuid
        AND o.status = 'PENDING'
        AND o.expires_at > clock_timestamp()
      ORDER BY o.created_at ASC, o.batch_position ASC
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

const NOT_AVAILABLE = 'The offer is not available.';

function notAvailable(): AppError {
  return new AppError(409, 'OFFER_NOT_AVAILABLE', NOT_AVAILABLE);
}

/** Still waiting for an answer, in time and with its reserved place. */
function isOpen(offer: LockedOffer): boolean {
  return offer.status === 'PENDING' && !offer.due && offer.reservationReleasedAt === null;
}

export async function acceptRiderOffer(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
): Promise<{ order_id: string; offer_id: string; status: 'ASSIGNED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    const orderId = await withTransactionRetry('rider.offers.accept', () =>
      prisma.$transaction(async (tx) => {
        const offer = await lockOffer(tx, offerId, riderId);
        if (offer?.status === 'ACCEPTED' && offer.assignedRiderId === riderId) {
          return offer.orderId;
        }
        if (
          !offer ||
          !isOpen(offer) ||
          offer.orderStatus !== 'READY' ||
          offer.paymentStatus !== 'SUCCEEDED' ||
          offer.assignedRiderId
        ) {
          throw notAvailable();
        }

        // The rider's place was reserved with the offer, so the load does not change here.
        await tx.offer.update({
          where: { id: offerId },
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
          payload: { offer_id: offerId, rider_id: riderId },
        });
        await insertOutboxEvent(tx, {
          aggregateId: offer.orderId,
          eventType: 'dispatch.offer_accepted',
          payload: { order_id: offer.orderId, offer_id: offerId, rider_id: riderId },
        });
        return offer.orderId;
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
    return { order_id: orderId, offer_id: offerId, status: 'ASSIGNED' };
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
  /** Called after the commit if the order lost its offer. Not called for a repeated rejection. */
  onReleased?: (orderId: string) => void,
): Promise<{ offer_id: string; status: 'REJECTED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    const releasedOrderId = await withTransactionRetry('rider.offers.reject', () =>
      prisma.$transaction(async (tx) => {
        const offer = await lockOffer(tx, offerId, riderId);
        if (offer?.status === 'REJECTED') {
          return null;
        }
        if (!offer || !isOpen(offer)) {
          throw notAvailable();
        }

        await releaseOfferReservation(tx, offer, 'REJECTED');
        await insertOrderEvent(tx, {
          orderId: offer.orderId,
          eventType: 'dispatch.offer_rejected',
          payload: { offer_id: offerId, rider_id: riderId },
        });
        await insertOutboxEvent(tx, {
          aggregateId: offer.orderId,
          eventType: 'dispatch.requested',
          payload: { order_id: offer.orderId },
        });
        return offer.orderId;
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
    if (releasedOrderId) {
      onReleased?.(releasedOrderId);
    }
    return { offer_id: offerId, status: 'REJECTED' };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.reject',
      unavailableMessage: 'Offer rejection is temporarily unavailable.',
    });
  }
}
