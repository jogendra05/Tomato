import type { Prisma } from '@prisma/client';

export async function releaseOfferReservation(
  tx: Prisma.TransactionClient,
  offer: {
    id: string;
    riderId: string;
    reservationReleasedAt: Date | null;
  },
  nextStatus: 'REJECTED' | 'EXPIRED' | 'CANCELLED' | 'COMPLETED',
): Promise<boolean> {
  if (offer.reservationReleasedAt) {
    await tx.offer.update({
      where: { id: offer.id },
      data: { status: nextStatus },
    });
    return false;
  }

  const released = await tx.$executeRaw`
    UPDATE offers
    SET reservation_released_at = NOW(),
        status = ${nextStatus}::"OfferStatus",
        rejected_at = CASE WHEN ${nextStatus} = 'REJECTED' THEN NOW() ELSE rejected_at END
    WHERE id = ${offer.id}::uuid
      AND reservation_released_at IS NULL
  `;
  if (released === 0) {
    return false;
  }

  await tx.$executeRaw`
    UPDATE riders
    SET active_load = active_load - 1
    WHERE user_id = ${offer.riderId}::uuid
      AND active_load > 0
  `;
  return true;
}
