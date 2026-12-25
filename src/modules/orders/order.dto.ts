import type { Order, OrderItem } from '@prisma/client';

export type OrderDto = {
  id: string;
  status: Order['status'];
  total: number;
  currency: string;
  payment_status: Order['paymentStatus'];
  dispatch_status: Order['dispatchStatus'];
  refund_required: boolean;
  assigned_rider_id: string | null;
  eta_minutes: number | null;
  estimated_delivery_at: string | null;
  restaurant_id: string;
  customer_id: string;
  items: Array<{
    menu_item_id: string;
    name: string;
    quantity: number;
    unit_price: number;
    line_total: number;
  }>;
};

export function toOrderDto(order: Order & { items: OrderItem[] }): OrderDto {
  return {
    id: order.id,
    status: order.status,
    total: order.totalPaise,
    currency: order.currency,
    payment_status: order.paymentStatus,
    dispatch_status: order.dispatchStatus,
    refund_required: order.refundRequired,
    assigned_rider_id: order.assignedRiderId,
    eta_minutes: null,
    estimated_delivery_at: null,
    restaurant_id: order.restaurantId,
    customer_id: order.customerId,
    items: order.items.map((item) => ({
      menu_item_id: item.menuItemId,
      name: item.nameSnapshot,
      quantity: item.quantity,
      unit_price: item.unitPricePaise,
      line_total: item.lineTotalPaise,
    })),
  };
}
