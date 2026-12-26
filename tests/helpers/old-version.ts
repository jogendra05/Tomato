import type { Prisma, PrismaClient } from '@prisma/client';
import { releaseOfferReservation } from '../../src/modules/dispatch/release.js';
import { insertOrderEvent, insertOutboxEvent } from '../../src/modules/orders/outbox.js';

/**
 * What the version before batching does with offers, reduced to its reads and writes. It handles
 * every offer alone and does not know `batch_id`, `confirmed_at` or half answered batches.
 */
type Row = {
  id: string;
  order_id: string;
  rider_id: string;
  status: string;
  released: Date | null;
  live: boolean;
  due: boolean;
  order_status: string;
  assigned: string | null;
};

async function lock(tx: Prisma.TransactionClient, offerId: string): Promise<Row> {
  const { orderId, riderId } = await tx.offer.findUniqueOrThrow({ where: { id: offerId } });
  await tx.$queryRaw`SELECT id FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`;
  await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  const [row] = await tx.$queryRaw<Row[]>`
    SELECT o.id, o.order_id, o.rider_id, o.status::text, o.reservation_released_at AS released,
      (o.status = 'PENDING' AND o.expires_at > clock_timestamp()
        AND o.reservation_released_at IS NULL) AS live,
      o.expires_at <= clock_timestamp() AS due,
      ord.status::text AS order_status, ord.assigned_rider_id AS assigned
    FROM offers o INNER JOIN orders ord ON ord.id = o.order_id
    WHERE o.id = ${offerId}::uuid FOR UPDATE OF o`;
  return row!;
}

async function release(
  tx: Prisma.TransactionClient,
  row: Row,
  status: 'REJECTED' | 'EXPIRED' | 'CANCELLED',
): Promise<void> {
  await releaseOfferReservation(
    tx,
    { id: row.id, riderId: row.rider_id, reservationReleasedAt: row.released },
    status,
  );
}

const request = async (tx: Prisma.TransactionClient, orderId: string): Promise<void> => {
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: 'dispatch.requested',
    payload: { order_id: orderId },
  });
};

/** True means 200, false means 409. */
export async function oldAccept(
  prisma: PrismaClient,
  riderId: string,
  offerId: string,
): Promise<boolean> {
  return await prisma.$transaction(async (tx) => {
    const row = await lock(tx, offerId);
    if (row.status === 'ACCEPTED' && row.assigned === riderId) {
      return true;
    }
    if (!row.live || row.order_status !== 'READY' || row.assigned) {
      return false;
    }
    await tx.offer.update({
      where: { id: offerId },
      data: { status: 'ACCEPTED', acceptedAt: new Date() },
    });
    await tx.order.update({
      where: { id: row.order_id },
      data: { assignedRiderId: riderId, dispatchStatus: 'ASSIGNED', dispatchAttemptCount: 0 },
    });
    return true;
  });
}

export async function oldReject(
  prisma: PrismaClient,
  _riderId: string,
  offerId: string,
): Promise<boolean> {
  return await prisma.$transaction(async (tx) => {
    const row = await lock(tx, offerId);
    if (row.status === 'REJECTED') {
      return true;
    }
    if (!row.live) {
      return false;
    }
    await release(tx, row, 'REJECTED');
    await request(tx, row.order_id);
    return true;
  });
}

/** One pass of the expiry worker over these offers. */
export async function oldExpire(
  prisma: PrismaClient,
  offerIds: readonly string[],
  offline = false,
): Promise<void> {
  for (const offerId of offerIds) {
    await prisma.$transaction(async (tx) => {
      const row = await lock(tx, offerId);
      const pending = row.status === 'PENDING' && (row.due || offline);
      const abandoned =
        row.status === 'ACCEPTED' &&
        offline &&
        row.order_status === 'READY' &&
        row.assigned === row.rider_id;
      if (!pending && !abandoned) {
        return;
      }
      await release(tx, row, pending ? 'EXPIRED' : 'CANCELLED');
      if (row.order_status !== 'READY' || (pending && row.assigned)) {
        return;
      }
      await tx.order.update({
        where: { id: row.order_id },
        data: { assignedRiderId: null, dispatchStatus: 'QUEUED', nextDispatchAt: null },
      });
      await insertOrderEvent(tx, {
        orderId: row.order_id,
        eventType: pending ? 'dispatch.offer_expired' : 'dispatch.assignment_cleared',
        payload: { offer_id: row.id },
      });
      await request(tx, row.order_id);
    });
  }
}
