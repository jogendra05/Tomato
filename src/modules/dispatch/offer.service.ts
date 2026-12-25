import type { PrismaClient } from '@prisma/client';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { assertActiveAccount } from '../../shared/auth/account.js';
import { AppError } from '../../shared/errors/app-error.js';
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
        AND expires_at > NOW()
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

async function lockOfferGraph(
  tx: Parameters<Parameters<PrismaClient['$transaction']>[0]>[0],
  offerId: string,
): Promise<{ orderId: string; riderId: string }> {
  const preview = await tx.offer.findUnique({
    where: { id: offerId },
    select: { orderId: true, riderId: true },
  });
  if (!preview) {
    throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
  }

  await tx.$queryRaw`SELECT id FROM orders WHERE id = ${preview.orderId}::uuid FOR UPDATE`;
  await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${preview.riderId}::uuid FOR UPDATE`;
  await tx.$queryRaw`SELECT id FROM offers WHERE id = ${offerId}::uuid FOR UPDATE`;
  return preview;
}

export async function acceptRiderOffer(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
): Promise<{ order_id: string; offer_id: string; status: 'ASSIGNED' }> {
  try {
    await assertActiveAccount(prisma, { userId: riderId, role: 'RIDER' });
    return await prisma.$transaction(async (tx) => {
      const preview = await lockOfferGraph(tx, offerId);
      if (preview.riderId !== riderId) {
        throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
      }

      const offer = await tx.offer.findUniqueOrThrow({ where: { id: offerId } });
      const order = await tx.order.findUniqueOrThrow({ where: { id: offer.orderId } });

      if (offer.status === 'ACCEPTED' && order.assignedRiderId === riderId) {
        return { order_id: order.id, offer_id: offer.id, status: 'ASSIGNED' as const };
      }

      const live = await tx.$queryRaw<Array<{ id: string }>>`
        SELECT id FROM offers
        WHERE id = ${offerId}::uuid
          AND status = 'PENDING'
          AND expires_at > NOW()
          AND reservation_released_at IS NULL
      `;
      if (
        live.length === 0 ||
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
        where: { id: order.id },
        data: { assignedRiderId: riderId, dispatchStatus: 'ASSIGNED' },
      });
      await insertOrderEvent(tx, {
        orderId: order.id,
        eventType: 'dispatch.offer_accepted',
        payload: { offer_id: offer.id, rider_id: riderId },
      });
      await insertOutboxEvent(tx, {
        aggregateId: order.id,
        eventType: 'dispatch.offer_accepted',
        payload: { order_id: order.id, offer_id: offer.id, rider_id: riderId },
      });
      return { order_id: order.id, offer_id: offer.id, status: 'ASSIGNED' as const };
    }, INTERACTIVE_TRANSACTION_OPTIONS);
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
    return await prisma.$transaction(async (tx) => {
      const preview = await lockOfferGraph(tx, offerId);
      if (preview.riderId !== riderId) {
        throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'The offer is not available.');
      }

      const offer = await tx.offer.findUniqueOrThrow({ where: { id: offerId } });
      if (offer.status === 'REJECTED') {
        return { offer_id: offer.id, status: 'REJECTED' as const };
      }

      const live = await tx.$queryRaw<Array<{ id: string }>>`
        SELECT id FROM offers
        WHERE id = ${offerId}::uuid
          AND status = 'PENDING'
          AND expires_at > NOW()
      `;
      if (live.length === 0) {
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
    }, INTERACTIVE_TRANSACTION_OPTIONS);
  } catch (error: unknown) {
    rethrowMappedError(error, {
      operation: 'rider.offers.reject',
      unavailableMessage: 'Offer rejection is temporarily unavailable.',
    });
  }
}
