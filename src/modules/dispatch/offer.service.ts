import type { Prisma, PrismaClient } from '@prisma/client';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { assertActiveAccount } from '../../shared/auth/account.js';
import { AppError } from '../../shared/errors/app-error.js';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import { insertOrderEvent, insertOutboxEvent } from '../orders/outbox.js';
import { lockOfferGroup, UNCONFIRMED, type LockedOffer } from './offer-group.js';
import { releaseOfferReservation } from './release.js';

export type RiderOfferList = {
  offers: Array<{ offer_id: string; order_id: string }>;
};

/**
 * Offers the rider still has to answer. Accepting one offer of a batch assigns both orders, and the
 * other one stays listed until the rider answers it too, so no rider holds an order unknowingly.
 */
export async function listRiderOffers(
  prisma: PrismaClient,
  riderId: string,
): Promise<RiderOfferList> {
  try {
    const offers = await prisma.$queryRaw<Array<{ id: string; order_id: string }>>`
      SELECT o.id, o.order_id
      FROM offers o
      WHERE o.rider_id = ${riderId}::uuid
        AND o.status IN ('PENDING', 'ACCEPTED')
        AND o.expires_at > clock_timestamp()
        AND (
          o.status = 'PENDING'
          OR (
            ${UNCONFIRMED}
            AND EXISTS (SELECT 1 FROM orders ord WHERE ord.id = o.order_id AND ord.status = 'READY')
          )
        )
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

/** The offer a rider answers, and the offers that are decided with it, by order of pickup. */
async function lockRiderOffer(
  tx: Prisma.TransactionClient,
  offerId: string,
  riderId: string,
): Promise<{ offer: LockedOffer; pending: LockedOffer[] }> {
  const offers = await lockOfferGroup(tx, offerId, riderId);
  const offer = offers.find((member) => member.id === offerId);
  if (!offer) {
    throw notAvailable();
  }
  return { offer, pending: offers.filter((member) => member.status === 'PENDING') };
}

export async function acceptRiderOffer(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
  /** Called after the commit for every order that this answer assigned or confirmed. */
  onAssigned?: (orderId: string) => void,
): Promise<{ order_id: string; offer_id: string; status: 'ASSIGNED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    const { offer, orderIds } = await withTransactionRetry('rider.offers.accept', () =>
      prisma.$transaction(async (tx) => {
        const { offer, pending } = await lockRiderOffer(tx, offerId, riderId);

        if (offer.status === 'ACCEPTED' && offer.assignedRiderId === riderId) {
          if (offer.unconfirmed) {
            // The deadline holds although the expiry worker may not have taken the order back yet.
            if (offer.due) {
              throw notAvailable();
            }
            const now = new Date();
            await tx.offer.update({
              where: { id: offer.id },
              data: { acceptedAt: now, confirmedAt: now },
            });
          }
          return { offer, orderIds: [offer.orderId] };
        }

        // All offers of a batch are accepted together, or none is.
        if (
          offer.status !== 'PENDING' ||
          !pending.every(
            (member) =>
              member.live &&
              member.orderStatus === 'READY' &&
              member.paymentStatus === 'SUCCEEDED' &&
              !member.assignedRiderId,
          )
        ) {
          throw notAvailable();
        }

        const now = new Date();
        for (const member of pending) {
          const answered = member.id === offer.id;
          await tx.offer.update({
            where: { id: member.id },
            data: {
              status: 'ACCEPTED',
              // Empty means that the rider still has to answer this one. See UNCONFIRMED.
              acceptedAt: answered ? now : null,
              confirmedAt: answered && member.batchId ? now : null,
            },
          });
          await tx.order.update({
            where: { id: member.orderId },
            data: {
              assignedRiderId: riderId,
              dispatchStatus: 'ASSIGNED',
              // If this rider drops out, the search for the next one gets all its retries.
              dispatchAttemptCount: 0,
            },
          });
          await insertOrderEvent(tx, {
            orderId: member.orderId,
            eventType: 'dispatch.offer_accepted',
            payload: { offer_id: member.id, rider_id: riderId },
          });
          await insertOutboxEvent(tx, {
            aggregateId: member.orderId,
            eventType: 'dispatch.offer_accepted',
            payload: { order_id: member.orderId, offer_id: member.id, rider_id: riderId },
          });
        }
        return { offer, orderIds: pending.map((member) => member.orderId) };
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
    if (onAssigned) {
      orderIds.forEach(onAssigned);
    }
    return { order_id: offer.orderId, offer_id: offer.id, status: 'ASSIGNED' };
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
  /** Called after the commit for every order that lost its offer or its rider. */
  onReleased?: (orderId: string) => void,
): Promise<{ offer_id: string; status: 'REJECTED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    const released = await withTransactionRetry('rider.offers.reject', () =>
      prisma.$transaction(async (tx) => {
        const { offer, pending } = await lockRiderOffer(tx, offerId, riderId);
        if (offer.status === 'REJECTED') {
          return [];
        }

        // The rider took the batch through its other offer, and now declines this order.
        const declined =
          offer.unconfirmed && offer.orderStatus === 'READY' && offer.assignedRiderId === riderId;
        if (!declined && !offer.live) {
          throw notAvailable();
        }

        const ending = declined ? [offer] : pending;
        for (const member of ending) {
          await releaseOfferReservation(tx, member, 'REJECTED');
          if (declined) {
            await tx.order.updateMany({
              where: { id: member.orderId },
              data: { assignedRiderId: null, dispatchStatus: 'QUEUED', nextDispatchAt: null },
            });
          }
          await insertOrderEvent(tx, {
            orderId: member.orderId,
            eventType: 'dispatch.offer_rejected',
            payload: { offer_id: member.id, rider_id: riderId },
          });
          await insertOutboxEvent(tx, {
            aggregateId: member.orderId,
            eventType: 'dispatch.requested',
            payload: { order_id: member.orderId },
          });
        }
        return ending.map((member) => member.orderId);
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
    if (onReleased) {
      released.forEach(onReleased);
    }
    return { offer_id: offerId, status: 'REJECTED' };
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.reject',
      unavailableMessage: 'Offer rejection is temporarily unavailable.',
    });
  }
}
