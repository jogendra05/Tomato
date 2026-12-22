import { describe, expect, it } from 'vitest';
import { decideTransition } from '../src/modules/orders/state-machine.js';

const restaurantId = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
const customerId = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
const riderId = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc';

const placedUnpaid = {
  status: 'PLACED' as const,
  paymentStatus: 'PENDING' as const,
  customerId,
  restaurantId,
  assignedRiderId: null,
};

describe('order state machine', () => {
  it('rejects unpaid restaurant acceptance', () => {
    const decision = decideTransition({
      order: placedUnpaid,
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'ACCEPTED',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'PAYMENT_REQUIRED' });
  });

  it('allows paid restaurant acceptance', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, paymentStatus: 'SUCCEEDED' },
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'ACCEPTED',
    });
    expect(decision).toEqual({ kind: 'apply', nextStatus: 'ACCEPTED' });
  });

  it('treats repeating the current status as a no-op', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, status: 'READY', paymentStatus: 'SUCCEEDED' },
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'READY',
    });
    expect(decision).toEqual({ kind: 'noop' });
  });

  it('rejects a no-op status repeat from an unauthorized actor', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, status: 'ACCEPTED', paymentStatus: 'SUCCEEDED' },
      actor: { userId: customerId, role: 'CUSTOMER' },
      nextStatus: 'ACCEPTED',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'FORBIDDEN' });
  });

  it('rejects skipping from PLACED to READY', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, paymentStatus: 'SUCCEEDED' },
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'READY',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'INVALID_ORDER_TRANSITION' });
  });

  it('allows the assigned rider to pick up a READY order', () => {
    const decision = decideTransition({
      order: {
        status: 'READY',
        paymentStatus: 'SUCCEEDED',
        customerId,
        restaurantId,
        assignedRiderId: riderId,
      },
      actor: { userId: riderId, role: 'RIDER' },
      nextStatus: 'PICKED_UP',
    });
    expect(decision).toEqual({ kind: 'apply', nextStatus: 'PICKED_UP' });
  });

  it('rejects READY to ACCEPTED as an illegal transition', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, status: 'READY', paymentStatus: 'SUCCEEDED' },
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'ACCEPTED',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'INVALID_ORDER_TRANSITION' });
  });

  it('rejects customer acceptance of a paid order', () => {
    const decision = decideTransition({
      order: { ...placedUnpaid, paymentStatus: 'SUCCEEDED' },
      actor: { userId: customerId, role: 'CUSTOMER' },
      nextStatus: 'ACCEPTED',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'FORBIDDEN' });
  });

  it('allows the owning customer to cancel a PLACED order', () => {
    const decision = decideTransition({
      order: placedUnpaid,
      actor: { userId: customerId, role: 'CUSTOMER' },
      nextStatus: 'CANCELLED',
    });
    expect(decision).toEqual({ kind: 'apply', nextStatus: 'CANCELLED' });
  });

  it('rejects cancelling a PICKED_UP order', () => {
    const decision = decideTransition({
      order: {
        status: 'PICKED_UP',
        paymentStatus: 'SUCCEEDED',
        customerId,
        restaurantId,
        assignedRiderId: riderId,
      },
      actor: { userId: restaurantId, role: 'RESTAURANT' },
      nextStatus: 'CANCELLED',
      reason: 'Too late',
    });
    expect(decision).toMatchObject({ kind: 'reject', code: 'INVALID_ORDER_TRANSITION' });
  });
});
