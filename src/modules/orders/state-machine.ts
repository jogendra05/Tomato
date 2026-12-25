import type { OrderStatus, PaymentStatus, UserRole } from '@prisma/client';

export type TransitionActor = {
  userId: string;
  role: UserRole;
};

export type TransitionOrder = {
  status: OrderStatus;
  paymentStatus: PaymentStatus;
  customerId: string;
  restaurantId: string;
  assignedRiderId: string | null;
  /** The restaurant's time to accept has passed, and the order is with operations. */
  acceptanceExpired?: boolean;
};

export type TransitionDecision =
  | { kind: 'noop' }
  | { kind: 'apply'; nextStatus: OrderStatus }
  | { kind: 'reject'; statusCode: number; code: string; message: string };

const FORWARD: Record<OrderStatus, OrderStatus | null> = {
  PLACED: 'ACCEPTED',
  ACCEPTED: 'READY',
  READY: 'PICKED_UP',
  PICKED_UP: 'DELIVERED',
  DELIVERED: null,
  CANCELLED: null,
};

export function decideTransition(options: {
  order: TransitionOrder;
  actor: TransitionActor;
  nextStatus: OrderStatus;
  reason?: string;
}): TransitionDecision {
  const { order, actor, nextStatus, reason } = options;

  if (!isOrderParty(order, actor)) {
    return forbidden();
  }

  if (order.status === nextStatus) {
    const unauthorized = authorizeNoop(order, actor, nextStatus);
    if (unauthorized) {
      return unauthorized;
    }
    return { kind: 'noop' };
  }

  if (nextStatus === 'CANCELLED') {
    return decideCancellation(order, actor, reason);
  }

  if (FORWARD[order.status] !== nextStatus) {
    return {
      kind: 'reject',
      statusCode: 409,
      code: 'INVALID_ORDER_TRANSITION',
      message: `The order cannot move from ${order.status} to ${nextStatus}.`,
    };
  }

  if (nextStatus === 'ACCEPTED') {
    if (actor.role !== 'RESTAURANT' || actor.userId !== order.restaurantId) {
      return forbidden();
    }
    if (order.paymentStatus !== 'SUCCEEDED') {
      return {
        kind: 'reject',
        statusCode: 409,
        code: 'PAYMENT_REQUIRED',
        message: 'The restaurant cannot accept an unpaid order.',
      };
    }
    if (order.acceptanceExpired) {
      return {
        kind: 'reject',
        statusCode: 409,
        code: 'ACCEPTANCE_DEADLINE_PASSED',
        message: 'The time to accept this order has passed.',
      };
    }
    return { kind: 'apply', nextStatus };
  }

  if (nextStatus === 'READY') {
    if (actor.role !== 'RESTAURANT' || actor.userId !== order.restaurantId) {
      return forbidden();
    }
    return { kind: 'apply', nextStatus };
  }

  if (nextStatus === 'PICKED_UP' || nextStatus === 'DELIVERED') {
    if (actor.role !== 'RIDER' || actor.userId !== order.assignedRiderId) {
      return forbidden();
    }
    return { kind: 'apply', nextStatus };
  }

  return {
    kind: 'reject',
    statusCode: 409,
    code: 'INVALID_ORDER_TRANSITION',
    message: `The order cannot move from ${order.status} to ${nextStatus}.`,
  };
}

function decideCancellation(
  order: TransitionOrder,
  actor: TransitionActor,
  reason: string | undefined,
): TransitionDecision {
  if (
    order.status === 'DELIVERED' ||
    order.status === 'CANCELLED' ||
    order.status === 'PICKED_UP'
  ) {
    return {
      kind: 'reject',
      statusCode: 409,
      code: 'INVALID_ORDER_TRANSITION',
      message: `The order cannot move from ${order.status} to CANCELLED.`,
    };
  }

  if (actor.role === 'ADMIN') {
    if (!reason) {
      return {
        kind: 'reject',
        statusCode: 422,
        code: 'VALIDATION_ERROR',
        message: 'A cancellation reason is required.',
      };
    }
    return { kind: 'apply', nextStatus: 'CANCELLED' };
  }

  if (order.status === 'PLACED') {
    if (actor.role !== 'CUSTOMER' || actor.userId !== order.customerId) {
      return forbidden();
    }
    return { kind: 'apply', nextStatus: 'CANCELLED' };
  }

  if (order.status === 'ACCEPTED' || order.status === 'READY') {
    if (actor.role !== 'RESTAURANT' || actor.userId !== order.restaurantId) {
      return forbidden();
    }
    if (!reason) {
      return {
        kind: 'reject',
        statusCode: 422,
        code: 'VALIDATION_ERROR',
        message: 'A cancellation reason is required.',
      };
    }
    return { kind: 'apply', nextStatus: 'CANCELLED' };
  }

  return {
    kind: 'reject',
    statusCode: 409,
    code: 'INVALID_ORDER_TRANSITION',
    message: `The order cannot move from ${order.status} to CANCELLED.`,
  };
}

function authorizeNoop(
  order: TransitionOrder,
  actor: TransitionActor,
  status: OrderStatus,
): TransitionDecision | null {
  if (status === 'ACCEPTED' || status === 'READY') {
    if (actor.role !== 'RESTAURANT' || actor.userId !== order.restaurantId) {
      return forbidden();
    }
    return null;
  }

  if (status === 'PICKED_UP' || status === 'DELIVERED') {
    if (actor.role !== 'RIDER' || actor.userId !== order.assignedRiderId) {
      return forbidden();
    }
    return null;
  }

  if (status === 'CANCELLED') {
    const allowed =
      actor.role === 'ADMIN' ||
      (actor.role === 'CUSTOMER' && actor.userId === order.customerId) ||
      (actor.role === 'RESTAURANT' && actor.userId === order.restaurantId);
    return allowed ? null : forbidden();
  }

  return forbidden();
}

function isOrderParty(order: TransitionOrder, actor: TransitionActor): boolean {
  if (actor.role === 'ADMIN') {
    return true;
  }
  if (actor.role === 'CUSTOMER') {
    return actor.userId === order.customerId;
  }
  if (actor.role === 'RESTAURANT') {
    return actor.userId === order.restaurantId;
  }
  if (actor.role === 'RIDER') {
    return actor.userId === order.assignedRiderId;
  }
  return false;
}

function forbidden(): TransitionDecision {
  return {
    kind: 'reject',
    statusCode: 403,
    code: 'FORBIDDEN',
    message: 'You are not allowed to perform this action.',
  };
}
