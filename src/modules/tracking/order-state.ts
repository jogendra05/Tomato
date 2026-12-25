import type { OrderStatus, PrismaClient } from '@prisma/client';

/** What tracking shows about an order. `sequence` is its last order event and orders all updates. */
export type TrackedOrder = {
  id: string;
  status: OrderStatus;
  dispatchStatus: string;
  assignedRiderId: string | null;
  customerId: string;
  restaurantId: string;
  deliveryLat: number;
  deliveryLng: number;
  restaurantLat: number;
  restaurantLng: number;
  sequence: number;
};

/** One statement, so the state and its sequence number always belong together. */
export async function readTrackedOrders(
  prisma: PrismaClient,
  orderIds: readonly string[],
): Promise<TrackedOrder[]> {
  if (orderIds.length === 0) {
    return [];
  }
  return await prisma.$queryRaw<TrackedOrder[]>`
    SELECT o.id, o.status::text AS status, o.dispatch_status::text AS "dispatchStatus",
      o.assigned_rider_id AS "assignedRiderId", o.customer_id AS "customerId",
      o.restaurant_id AS "restaurantId", o.delivery_lat AS "deliveryLat",
      o.delivery_lng AS "deliveryLng", r.lat AS "restaurantLat", r.lng AS "restaurantLng",
      COALESCE((SELECT MAX(e.sequence) FROM order_events e WHERE e.order_id = o.id), 0)::int
        AS sequence
    FROM orders o
    INNER JOIN restaurants r ON r.user_id = o.restaurant_id
    WHERE o.id = ANY(${orderIds}::uuid[])
  `;
}

/** The order is over, so nobody may follow its rider any more. */
export function isTrackingOver(status: string): boolean {
  return status === 'DELIVERED' || status === 'CANCELLED';
}
