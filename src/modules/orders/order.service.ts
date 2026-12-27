import { createHash } from 'node:crypto';
import {
  Prisma,
  type MenuItem,
  type Offer,
  type Order,
  type OrderStatus,
  type PrismaClient,
} from '@prisma/client';
import { withTransactionRetry } from '../../shared/database/transaction-retry.js';
import { INTERACTIVE_TRANSACTION_OPTIONS } from '../../config/constants.js';
import { assertActiveAccount } from '../../shared/auth/account.js';
import { POSTGRES_INT4_MAX } from '../../shared/database/limits.js';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { toOrderDto, type OrderDto } from './order.dto.js';
import type { CreateOrderRequest, UpdateOrderStatusRequest } from './order.schema.js';
import { insertOrderEvent, insertOutboxEvent } from './outbox.js';
import { decideTransition } from './state-machine.js';

type LockedOrder = Pick<
  Order,
  'id' | 'status' | 'paymentStatus' | 'customerId' | 'restaurantId' | 'assignedRiderId'
> & { acceptanceExpired: boolean };
type ActiveOffer = Pick<Offer, 'id' | 'riderId' | 'status' | 'reservationReleasedAt'>;

const orderInclude = { items: true } as const;
export { POSTGRES_INT4_MAX };

function assertPaiseFitsInt4(value: number): void {
  if (!Number.isInteger(value) || value < 0 || value > POSTGRES_INT4_MAX) {
    throw new AppError(422, 'VALIDATION_ERROR', 'Order total exceeds the supported amount.');
  }
}

function hashRequest(body: CreateOrderRequest): string {
  return createHash('sha256').update(JSON.stringify(body)).digest('hex');
}

function isUniqueConflict(error: unknown): boolean {
  return error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002';
}

function rethrowPersistenceFailure(error: unknown, operation: string, message: string): never {
  rethrowMappedError(error, { operation, unavailableMessage: message });
}

async function loadOrderDto(prisma: PrismaClient | Prisma.TransactionClient, orderId: string) {
  const order = await prisma.order.findUnique({
    where: { id: orderId },
    include: orderInclude,
  });
  if (!order) {
    throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
  }
  return toOrderDto(order);
}

type PricedItem = {
  menuItemId: string;
  nameSnapshot: string;
  unitPricePaise: number;
  quantity: number;
  lineTotalPaise: number;
};

function priceItems(
  requested: CreateOrderRequest['items'],
  menuItems: MenuItem[],
): { totalPaise: number; snapshots: PricedItem[] } {
  const menuById = new Map(menuItems.map((item) => [item.id, item]));
  const available = menuItems.filter((item) => item.isAvailable);
  // An item without an ID is found by its name, or else is the first one of the menu.
  const findByName = (name = ''): MenuItem | undefined =>
    available.find((item) => item.name.toLowerCase() === name.toLowerCase()) ?? available[0];
  let totalPaise = 0;
  const snapshots = requested.map((item) => {
    const menuItem = item.menu_item_id ? menuById.get(item.menu_item_id) : findByName(item.name);
    if (!menuItem || !menuItem.isAvailable) {
      throw new AppError(422, 'VALIDATION_ERROR', 'One or more menu items are unavailable.');
    }
    const lineTotal = menuItem.pricePaise * item.quantity;
    assertPaiseFitsInt4(menuItem.pricePaise);
    assertPaiseFitsInt4(lineTotal);
    totalPaise += lineTotal;
    assertPaiseFitsInt4(totalPaise);
    return {
      menuItemId: menuItem.id,
      nameSnapshot: menuItem.name,
      unitPricePaise: menuItem.pricePaise,
      quantity: item.quantity,
      lineTotalPaise: lineTotal,
    };
  });
  return { totalPaise, snapshots };
}

export async function createOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  idempotencyKey: string,
  request: CreateOrderRequest,
): Promise<OrderDto> {
  const requestHash = hashRequest(request);
  const menuItemIds = request.items.flatMap((item) => item.menu_item_id ?? []);
  const address = request.delivery_address;

  try {
    // Read before opening the transaction: a burst must not hold pooled connections while it reads.
    const [, existing, restaurant] = await Promise.all([
      assertActiveAccount(prisma, actor),
      prisma.idempotencyRecord.findUnique({
        where: {
          actorId_idempotencyKey: {
            actorId: actor.userId,
            idempotencyKey,
          },
        },
      }),
      prisma.restaurant.findUnique({
        where: { userId: request.restaurant_id, isActive: true, user: { isActive: true } },
        include: {
          menuItems: {
            where: menuItemIds.length === request.items.length ? { id: { in: menuItemIds } } : {},
            orderBy: [{ pricePaise: 'asc' }, { id: 'asc' }],
          },
        },
      }),
    ]);
    if (existing) {
      if (existing.requestHash !== requestHash) {
        throw new AppError(409, 'IDEMPOTENCY_KEY_REUSED', 'This Idempotency-Key was already used.');
      }
      return await loadOrderDto(prisma, existing.orderId);
    }
    if (!restaurant) {
      throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
    }

    const { totalPaise, snapshots } = priceItems(request.items, restaurant.menuItems);

    return await prisma.$transaction(async (tx) => {
      const order = await tx.order.create({
        data: {
          customerId: actor.userId,
          restaurantId: restaurant.userId,
          status: 'PLACED',
          paymentStatus: 'PENDING',
          dispatchStatus: 'NOT_QUEUED',
          totalPaise,
          currency: 'INR',
          deliveryLine1: address?.line1 ?? 'Address not given',
          deliveryLat: address?.lat ?? restaurant.lat,
          deliveryLng: address?.lng ?? restaurant.lng,
        },
      });

      // The unique key decides concurrent duplicates, so take it before the remaining writes.
      await tx.idempotencyRecord.create({
        data: {
          actorId: actor.userId,
          idempotencyKey,
          requestHash,
          orderId: order.id,
        },
      });

      const items = await tx.orderItem.createManyAndReturn({
        data: snapshots.map((snapshot) => ({ ...snapshot, orderId: order.id })),
      });
      await tx.payment.create({
        data: {
          orderId: order.id,
          status: 'PENDING',
          amountPaise: totalPaise,
          currency: 'INR',
        },
      });
      await insertOrderEvent(tx, {
        orderId: order.id,
        eventType: 'order.created',
        payload: { status: 'PLACED', total: totalPaise },
      });
      await insertOutboxEvent(tx, {
        aggregateId: order.id,
        eventType: 'order.created',
        payload: { order_id: order.id, status: 'PLACED', total: totalPaise },
      });

      return toOrderDto({ ...order, items });
    }, INTERACTIVE_TRANSACTION_OPTIONS);
  } catch (error: unknown) {
    if (error instanceof AppError) {
      throw error;
    }
    if (isUniqueConflict(error)) {
      try {
        const raced = await prisma.idempotencyRecord.findUnique({
          where: {
            actorId_idempotencyKey: {
              actorId: actor.userId,
              idempotencyKey,
            },
          },
        });
        if (!raced) {
          throw new AppError(
            409,
            'IDEMPOTENCY_KEY_REUSED',
            'This Idempotency-Key was already used.',
          );
        }
        if (raced.requestHash !== requestHash) {
          throw new AppError(
            409,
            'IDEMPOTENCY_KEY_REUSED',
            'This Idempotency-Key was already used.',
          );
        }
        return await loadOrderDto(prisma, raced.orderId);
      } catch (recoveryError: unknown) {
        rethrowPersistenceFailure(
          recoveryError,
          'order.create.idempotency_recovery',
          'Order creation is temporarily unavailable.',
        );
      }
    }
    rethrowPersistenceFailure(error, 'order.create', 'Order creation is temporarily unavailable.');
  }
}

export async function getOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  orderId: string,
): Promise<OrderDto> {
  try {
    const order = await prisma.order.findUnique({
      where: { id: orderId },
      include: orderInclude,
    });
    if (!order) {
      throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
    }

    const allowed =
      actor.role === 'ADMIN' ||
      (actor.role === 'CUSTOMER' && actor.userId === order.customerId) ||
      (actor.role === 'RESTAURANT' && actor.userId === order.restaurantId) ||
      (actor.role === 'RIDER' && actor.userId === order.assignedRiderId);

    if (!allowed) {
      throw new AppError(403, 'FORBIDDEN', 'You are not allowed to perform this action.');
    }

    return toOrderDto(order);
  } catch (error: unknown) {
    rethrowPersistenceFailure(error, 'order.read', 'Order read is temporarily unavailable.');
  }
}

export async function updateOrderStatus(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  orderId: string,
  request: UpdateOrderStatusRequest,
  /** Called after the commit for a rider who no longer has to deliver this order. */
  onRiderFreed?: (riderId: string) => void,
): Promise<OrderDto> {
  let freedRiderId: string | null = null;
  try {
    await assertActiveAccount(prisma, actor);
    await withTransactionRetry('order.update', () =>
      prisma.$transaction(async (tx) => {
        const locked = await tx.$queryRaw<LockedOrder[]>`
          SELECT id, status::text AS status, payment_status::text AS "paymentStatus",
            customer_id AS "customerId", restaurant_id AS "restaurantId",
            assigned_rider_id AS "assignedRiderId",
            COALESCE(accept_deadline_at <= clock_timestamp(), FALSE) AS "acceptanceExpired"
          FROM orders WHERE id = ${orderId}::uuid FOR UPDATE
        `;
        const order = locked[0];
        if (!order) {
          throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
        }

        const decision = decideTransition({
          order,
          actor: { userId: actor.userId, role: actor.role },
          nextStatus: request.status,
          reason: request.reason,
        });

        if (decision.kind === 'reject') {
          throw new AppError(decision.statusCode, decision.code, decision.message);
        }
        if (decision.kind === 'noop') {
          return;
        }

        if (decision.nextStatus === 'CANCELLED') {
          freedRiderId = await cancelLockedOrder(tx, order, request.reason ?? null);
          return;
        }

        await applyForwardTransition(tx, order, decision.nextStatus);
        if (decision.nextStatus === 'DELIVERED') {
          freedRiderId = order.assignedRiderId;
        }
      }, INTERACTIVE_TRANSACTION_OPTIONS),
    );
  } catch (error: unknown) {
    rethrowPersistenceFailure(error, 'order.update', 'Order update is temporarily unavailable.');
  }
  if (freedRiderId) {
    onRiderFreed?.(freedRiderId);
  }

  try {
    return await loadOrderDto(prisma, orderId);
  } catch (error: unknown) {
    rethrowPersistenceFailure(
      error,
      'order.update.read',
      'Order update is temporarily unavailable.',
    );
  }
}

async function applyForwardTransition(
  tx: Prisma.TransactionClient,
  order: LockedOrder,
  nextStatus: OrderStatus,
): Promise<void> {
  const orderId = order.id;
  const now = new Date();
  let assignment: ActiveOffer | null = null;

  if (nextStatus === 'PICKED_UP' || nextStatus === 'DELIVERED') {
    assignment = await lockAssignment(tx, order);
    assertAcceptedOffer(order, assignment);
  }

  if (nextStatus === 'ACCEPTED') {
    await tx.order.update({
      where: { id: orderId },
      data: { status: 'ACCEPTED', acceptedAt: now },
    });
    await insertOrderEvent(tx, {
      orderId,
      eventType: 'order.accepted',
      payload: { status: 'ACCEPTED' },
    });
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'order.accepted',
      payload: { order_id: orderId, status: 'ACCEPTED' },
    });
    return;
  }

  if (nextStatus === 'READY') {
    await tx.order.update({
      where: { id: orderId },
      data: { status: 'READY', readyAt: now, dispatchStatus: 'QUEUED' },
    });
    await insertOrderEvent(tx, {
      orderId,
      eventType: 'order.ready',
      payload: { status: 'READY' },
    });
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'order.ready',
      payload: { order_id: orderId, status: 'READY' },
    });
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'dispatch.requested',
      payload: { order_id: orderId },
    });
    return;
  }

  if (nextStatus === 'PICKED_UP') {
    await tx.order.update({
      where: { id: orderId },
      data: { status: 'PICKED_UP', pickedUpAt: now },
    });
    await insertOrderEvent(tx, {
      orderId,
      eventType: 'order.picked_up',
      payload: { status: 'PICKED_UP' },
    });
    await insertOutboxEvent(tx, {
      aggregateId: orderId,
      eventType: 'order.picked_up',
      payload: { order_id: orderId, status: 'PICKED_UP' },
    });
    return;
  }

  await tx.order.update({
    where: { id: orderId },
    data: { status: 'DELIVERED', deliveredAt: now },
  });
  await releaseAssignment(tx, assignment, 'COMPLETED');
  await insertOrderEvent(tx, {
    orderId,
    eventType: 'order.delivered',
    payload: { status: 'DELIVERED' },
  });
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: 'order.delivered',
    payload: { order_id: orderId, status: 'DELIVERED' },
  });
}

/** Returns the rider who had the order or an offer for it. */
async function cancelLockedOrder(
  tx: Prisma.TransactionClient,
  order: LockedOrder,
  reason: string | null,
): Promise<string | null> {
  const orderId = order.id;
  const assignment = await lockAssignment(tx, order);
  await releaseAssignment(tx, assignment, 'CANCELLED');

  await tx.order.update({
    where: { id: orderId },
    data: {
      status: 'CANCELLED',
      cancelledAt: new Date(),
      cancellationReason: reason,
      // A cancelled order is no longer queued, waiting or assigned.
      dispatchStatus: 'NOT_QUEUED',
      nextDispatchAt: null,
      assignedRiderId: null,
      opsAttentionReason: null,
      opsAttentionAt: null,
      refundRequired: order.paymentStatus === 'SUCCEEDED',
    },
  });
  await insertOrderEvent(tx, {
    orderId,
    eventType: 'order.cancelled',
    payload: { status: 'CANCELLED', reason },
  });
  await insertOutboxEvent(tx, {
    aggregateId: orderId,
    eventType: 'order.cancelled',
    payload: { order_id: orderId, status: 'CANCELLED' },
  });
  return assignment?.riderId ?? null;
}

function assertAcceptedOffer(
  order: LockedOrder,
  offer: ActiveOffer | null,
): asserts offer is ActiveOffer {
  if (
    !order.assignedRiderId ||
    offer?.status !== 'ACCEPTED' ||
    offer.riderId !== order.assignedRiderId
  ) {
    throw new AppError(
      409,
      'INVALID_ORDER_TRANSITION',
      'The order cannot move until a rider has accepted the offer.',
    );
  }
}

/**
 * Locks Rider, then Offer; the caller already holds the order lock. Every change to an offer takes
 * the order lock first, so the offer read here cannot change before the transaction ends.
 */
async function lockAssignment(
  tx: Prisma.TransactionClient,
  order: LockedOrder,
): Promise<ActiveOffer | null> {
  const activeOffer = await tx.offer.findFirst({
    where: { orderId: order.id, status: { in: ['PENDING', 'ACCEPTED'] } },
    select: { id: true, riderId: true, status: true, reservationReleasedAt: true },
  });

  const riderId = order.assignedRiderId ?? activeOffer?.riderId;
  if (riderId) {
    await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  }
  if (activeOffer) {
    await tx.$queryRaw`SELECT id FROM offers WHERE id = ${activeOffer.id}::uuid FOR UPDATE`;
  }
  return activeOffer;
}

async function releaseAssignment(
  tx: Prisma.TransactionClient,
  activeOffer: ActiveOffer | null,
  offerStatus: 'CANCELLED' | 'COMPLETED',
): Promise<void> {
  if (!activeOffer) {
    return;
  }

  if (!activeOffer.reservationReleasedAt) {
    await tx.$executeRaw`
      UPDATE riders
      SET active_load = active_load - 1
      WHERE user_id = ${activeOffer.riderId}::uuid AND active_load > 0
    `;
  }

  await tx.offer.update({
    where: { id: activeOffer.id },
    data: {
      status: offerStatus,
      reservationReleasedAt: activeOffer.reservationReleasedAt ?? new Date(),
    },
  });
}
