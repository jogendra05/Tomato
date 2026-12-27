import type { OfferStatus, OrderStatus, PaymentStatus, Prisma } from '@prisma/client';

/** An offer with its order, both locked. */
export type LockedOffer = {
  id: string;
  orderId: string;
  riderId: string;
  status: OfferStatus;
  reservationReleasedAt: Date | null;
  /** The time to answer has passed. */
  due: boolean;
  orderStatus: OrderStatus;
  paymentStatus: PaymentStatus;
  assignedRiderId: string | null;
};

/**
 * Locks the order, then the rider, then the offer. Returns null if the offer does not exist or
 * belongs to another rider. The other offer of a batch is not locked: every offer has its own
 * order, its own answer and its own reserved place.
 */
export async function lockOffer(
  tx: Prisma.TransactionClient,
  offerId: string,
  riderId: string,
): Promise<LockedOffer | null> {
  // Order and rider of an offer never change, so they may be read before the locks.
  const target = await tx.offer.findFirst({
    where: { id: offerId, riderId },
    select: { orderId: true },
  });
  if (!target) {
    return null;
  }
  await tx.$queryRaw`SELECT id FROM orders WHERE id = ${target.orderId}::uuid FOR UPDATE`;
  await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  // Expiry is compared with the current time. NOW() is when the transaction began, which can be
  // long before the locks above were granted. This lock itself never waits, because whoever changes
  // an offer holds the order lock.
  const [offer] = await tx.$queryRaw<LockedOffer[]>`
    SELECT o.id, o.order_id AS "orderId", o.rider_id AS "riderId", o.status::text AS status,
      o.reservation_released_at AS "reservationReleasedAt",
      o.expires_at <= clock_timestamp() AS due,
      ord.status::text AS "orderStatus", ord.payment_status::text AS "paymentStatus",
      ord.assigned_rider_id AS "assignedRiderId"
    FROM offers o
    INNER JOIN orders ord ON ord.id = o.order_id
    WHERE o.id = ${offerId}::uuid
    FOR UPDATE OF o
  `;
  return offer ?? null;
}
