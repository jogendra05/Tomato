import { createHash } from 'node:crypto';
import { Prisma, type OrderStatus, type PrismaClient } from '@prisma/client';
import { AppError } from '../../shared/errors/app-error.js';
import { rethrowMappedError } from '../../shared/errors/map-error.js';
import type { AuthPrincipal } from '../../shared/auth/types.js';
import { toOrderDto, type OrderDto } from './order.dto.js';
import type { CreateOrderRequest, UpdateOrderStatusRequest } from './order.schema.js';
import { insertOrderEvent, insertOutboxEvent } from './outbox.js';
import { decideTransition } from './state-machine.js';

const orderInclude = { items: true } as const;
export const POSTGRES_INT4_MAX = 2_147_483_647;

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

export async function createOrder(
  prisma: PrismaClient,
  actor: AuthPrincipal,
  idempotencyKey: string,
  request: CreateOrderRequest,
): Promise<OrderDto> {
  const requestHash = hashRequest(request);

  try {
    const existing = await prisma.idempotencyRecord.findUnique({
      where: {
        actorId_idempotencyKey: {
          actorId: actor.userId,
          idempotencyKey,
        },
      },
    });
    if (existing) {
      if (existing.requestHash !== requestHash) {
        throw new AppError(409, 'IDEMPOTENCY_KEY_REUSED', 'This Idempotency-Key was already used.');
      }
      return await loadOrderDto(prisma, existing.orderId);
    }

    const orderId = await prisma.$transaction(async (tx) => {
      const restaurant = await tx.restaurant.findUnique({
        where: { userId: request.restaurant_id },
      });
      if (!restaurant || !restaurant.isActive) {
        throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
      }

      const menuItemIds = request.items.map((item) => item.menu_item_id);
      const menuItems = await tx.menuItem.findMany({
        where: { id: { in: menuItemIds }, restaurantId: restaurant.userId },
      });
      const menuById = new Map(menuItems.map((item) => [item.id, item]));

      let totalPaise = 0;
      const snapshots = request.items.map((item) => {
        const menuItem = menuById.get(item.menu_item_id);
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

      const order = await tx.order.create({
        data: {
          customerId: actor.userId,
          restaurantId: restaurant.userId,
          status: 'PLACED',
          paymentStatus: 'PENDING',
          dispatchStatus: 'NOT_QUEUED',
          totalPaise,
          currency: 'INR',
          deliveryLine1: request.delivery_address.line1,
          deliveryLat: request.delivery_address.lat,
          deliveryLng: request.delivery_address.lng,
          items: { create: snapshots },
          payment: {
            create: {
              status: 'PENDING',
              amountPaise: totalPaise,
              currency: 'INR',
            },
          },
        },
      });

      await tx.idempotencyRecord.create({
        data: {
          actorId: actor.userId,
          idempotencyKey,
          requestHash,
          orderId: order.id,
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

      return order.id;
    });

    return await loadOrderDto(prisma, orderId);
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
): Promise<OrderDto> {
  try {
    await prisma.$transaction(async (tx) => {
      const locked = await tx.$queryRaw<Array<{ id: string }>>`
        SELECT id FROM orders WHERE id = ${orderId}::uuid FOR UPDATE
      `;
      if (locked.length === 0) {
        throw new AppError(404, 'NOT_FOUND', 'The requested resource was not found.');
      }

      const order = await tx.order.findUniqueOrThrow({ where: { id: orderId } });
      const decision = decideTransition({
        order: {
          status: order.status,
          paymentStatus: order.paymentStatus,
          customerId: order.customerId,
          restaurantId: order.restaurantId,
          assignedRiderId: order.assignedRiderId,
        },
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
        await cancelLockedOrder(tx, order.id, request.reason ?? null, order.paymentStatus);
        return;
      }

      await applyForwardTransition(tx, order.id, decision.nextStatus);
    });
  } catch (error: unknown) {
    rethrowPersistenceFailure(error, 'order.update', 'Order update is temporarily unavailable.');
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
  orderId: string,
  nextStatus: OrderStatus,
): Promise<void> {
  const now = new Date();

  if (nextStatus === 'PICKED_UP' || nextStatus === 'DELIVERED') {
    await lockAssignment(tx, orderId);
    await assertAcceptedOffer(tx, orderId);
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
  await releaseAssignment(tx, orderId, 'COMPLETED');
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

async function cancelLockedOrder(
  tx: Prisma.TransactionClient,
  orderId: string,
  reason: string | null,
  paymentStatus: 'PENDING' | 'SUCCEEDED',
): Promise<void> {
  await lockAssignment(tx, orderId);
  await releaseAssignment(tx, orderId, 'CANCELLED');

  await tx.order.update({
    where: { id: orderId },
    data: {
      status: 'CANCELLED',
      cancelledAt: new Date(),
      cancellationReason: reason,
      assignedRiderId: null,
      refundRequired: paymentStatus === 'SUCCEEDED',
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
}

async function assertAcceptedOffer(tx: Prisma.TransactionClient, orderId: string): Promise<void> {
  const order = await tx.order.findUniqueOrThrow({
    where: { id: orderId },
    select: { assignedRiderId: true },
  });
  if (!order.assignedRiderId) {
    throw new AppError(
      409,
      'INVALID_ORDER_TRANSITION',
      'The order cannot move until a rider has accepted the offer.',
    );
  }
  const acceptedOffer = await tx.offer.findFirst({
    where: {
      orderId,
      status: 'ACCEPTED',
      riderId: order.assignedRiderId,
    },
    select: { id: true },
  });
  if (!acceptedOffer) {
    throw new AppError(
      409,
      'INVALID_ORDER_TRANSITION',
      'The order cannot move until a rider has accepted the offer.',
    );
  }
}

async function lockAssignment(tx: Prisma.TransactionClient, orderId: string): Promise<void> {
  const order = await tx.order.findUniqueOrThrow({
    where: { id: orderId },
    select: { assignedRiderId: true },
  });
  const activeOffer = await tx.offer.findFirst({
    where: { orderId, status: { in: ['PENDING', 'ACCEPTED'] } },
    select: { id: true, riderId: true },
  });

  const riderId = order.assignedRiderId ?? activeOffer?.riderId;
  if (riderId) {
    await tx.$queryRaw`SELECT user_id FROM riders WHERE user_id = ${riderId}::uuid FOR UPDATE`;
  }
  if (activeOffer) {
    await tx.$queryRaw`SELECT id FROM offers WHERE id = ${activeOffer.id}::uuid FOR UPDATE`;
  }
}

async function releaseAssignment(
  tx: Prisma.TransactionClient,
  orderId: string,
  offerStatus: 'CANCELLED' | 'COMPLETED',
): Promise<void> {
  const activeOffer = await tx.offer.findFirst({
    where: { orderId, status: { in: ['PENDING', 'ACCEPTED'] } },
  });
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
