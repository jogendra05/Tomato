import { Prisma, type OfferStatus, type OrderStatus, type PaymentStatus } from '@prisma/client';

/** An offer with its order, both locked. */
export type LockedOffer = {
  id: string;
  orderId: string;
  riderId: string;
  status: OfferStatus;
  batchId: string | null;
  /**
   * Accepted through the other offer of its batch. The rider has not answered this one yet, and has
   * until its original deadline to do so.
   */
  unconfirmed: boolean;
  reservationReleasedAt: Date | null;
  /** The time to answer has passed. */
  due: boolean;
  /** Still pending, unexpired and holding its reservation. */
  live: boolean;
  orderStatus: OrderStatus;
  paymentStatus: PaymentStatus;
  assignedRiderId: string | null;
};

/**
 * Offer `o` was accepted through the other offer of its batch and has no stored answer of its own.
 * Every version of the API writes `accepted_at` when it accepts a pending offer, so only
 * `acceptRiderOffer` creates this state. An API without batching cannot end it: it answers a
 * repeated accept without storing anything.
 */
export const UNCONFIRMED = Prisma.sql`(
  o.status = 'ACCEPTED' AND o.accepted_at IS NULL AND o.batch_id IS NOT NULL
)`;

/**
 * Locks an offer and the other offer of its batch, if it has one: Orders by ascending id, then the
 * rider, then the offers. Returns them by order of pickup, or nothing if the offer does not exist
 * or belongs to another rider.
 */
export async function lockOfferGroup(
  tx: Prisma.TransactionClient,
  offerId: string,
  riderId: string,
): Promise<LockedOffer[]> {
  // Batch, orders and rider of an offer never change, so they may be read before the locks.
  const preview = await tx.$queryRaw<Array<{ id: string; order_id: string }>>`
    SELECT member.id, member.order_id
    FROM offers o
    INNER JOIN offers member ON member.id = o.id OR member.batch_id = o.batch_id
    WHERE o.id = ${offerId}::uuid AND o.rider_id = ${riderId}::uuid
  `;
  if (preview.length === 0) {
    return [];
  }
  await tx.$queryRaw`
    SELECT id FROM orders WHERE id = ANY(${preview.map((row) => row.order_id)}::uuid[])
    ORDER BY id FOR UPDATE
  `;
  await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  // Expiry is compared with the current time. NOW() is when the transaction began, which can be
  // long before the locks above were granted. The subquery reads the clock once for all rows, so a
  // batch is never half expired. This lock itself never waits, because whoever changes an offer
  // holds the order lock.
  return await tx.$queryRaw<LockedOffer[]>`
    SELECT o.id, o.order_id AS "orderId", o.rider_id AS "riderId", o.status::text AS status,
      o.batch_id AS "batchId", ${UNCONFIRMED} AS unconfirmed,
      o.reservation_released_at AS "reservationReleasedAt",
      o.expires_at <= (SELECT clock_timestamp()) AS due,
      (o.status = 'PENDING' AND o.expires_at > (SELECT clock_timestamp())
        AND o.reservation_released_at IS NULL) AS live,
      ord.status::text AS "orderStatus", ord.payment_status::text AS "paymentStatus",
      ord.assigned_rider_id AS "assignedRiderId"
    FROM offers o
    INNER JOIN orders ord ON ord.id = o.order_id
    WHERE o.id = ANY(${preview.map((row) => row.id)}::uuid[])
    ORDER BY o.batch_position, o.id
    FOR UPDATE OF o
  `;
}
