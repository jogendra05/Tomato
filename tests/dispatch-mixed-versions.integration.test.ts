import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { expireDueOffers } from '../src/modules/dispatch/expiry.service.js';
import { acceptRiderOffer, rejectRiderOffer } from '../src/modules/dispatch/offer.service.js';
import type { AppError } from '../src/shared/errors/app-error.js';
import { openBatchWorld, type BatchWorld, type Pair } from './helpers/batches.js';
import type { Actor } from './helpers/integration.js';
import { oldAccept, oldExpire, oldReject } from './helpers/old-version.js';

type Version = 'old' | 'new';
type Step = { version: Version; action: 'accept' | 'reject'; offer: 0 | 1 };

const VERSIONS = ['old', 'new'] as const;
const STEPS: Step[] = VERSIONS.flatMap((version) =>
  (['accept', 'reject'] as const).flatMap((action) =>
    ([0, 1] as const).map((offer) => ({ version, action, offer })),
  ),
);
const describeStep = (step: Step): string => `${step.version} ${step.action} ${step.offer}`;

/**
 * During an update, API and worker processes from before batching may work on the same database.
 * They see a batch as two single offers.
 */
describe('batches while an older version is still running', () => {
  let world: BatchWorld;
  let riders: Actor[];

  beforeAll(async () => {
    world = await openBatchWorld(10);
    riders = await world.newRiders(400);
  }, 60_000);

  afterAll(async () => {
    await world?.close();
  }, 30_000);

  beforeEach(() => async () => {
    await world.expectConsistent();
  });

  /** Whether the rider got 200. */
  async function run(pair: Pair, step: Step): Promise<boolean> {
    const { prisma } = world;
    const offerId = pair.offers[step.offer];
    if (step.version === 'old') {
      return await (step.action === 'accept' ? oldAccept : oldReject)(
        prisma,
        pair.rider.id,
        offerId,
      );
    }
    try {
      await (step.action === 'accept' ? acceptRiderOffer : rejectRiderOffer)(
        prisma,
        pair.rider.id,
        offerId,
      );
      return true;
    } catch (error: unknown) {
      expect((error as AppError).code).toBe('OFFER_NOT_AVAILABLE');
      return false;
    }
  }

  /** One pass of a worker. The rider stays online. */
  async function expire(version: Version, pair: Pair): Promise<void> {
    if (version === 'old') {
      await oldExpire(world.prisma, pair.offers);
      return;
    }
    const { prisma, redis, env } = world;
    expect((await expireDueOffers({ prisma, redis, env })).failed).toBe(0);
  }

  /** Runs the steps, passes the deadline and returns every broken promise. */
  async function play(steps: Step[], worker: Version, answersLate: boolean): Promise<string[]> {
    const pair = await world.offerPair([riders.pop()!]);
    const problems: string[] = [];
    const accepted = new Set<0 | 1>();
    const take = async (step: Step, late: boolean): Promise<void> => {
      const before = accepted.has(step.offer);
      if (!(await run(pair, step))) {
        return;
      }
      if (step.action === 'accept') {
        accepted.add(step.offer);
        if (late && !before) {
          problems.push(`accepted offer ${step.offer} after the deadline`);
        }
      } else if (before) {
        problems.push(`rejected offer ${step.offer} although it was accepted`);
      }
    };
    for (const step of steps) {
      await take(step, false);
    }
    await world.setDeadline(pair, -1);
    if (answersLate) {
      await take({ version: 'new', action: 'accept', offer: 0 }, true);
      await take({ version: 'new', action: 'accept', offer: 1 }, true);
    }
    await expire(worker, pair);
    await world.expectConsistent();
    // An old worker leaves an unanswered order with the rider until a new one looks at it.
    await expire('new', pair);
    for (const index of [0, 1] as const) {
      const order = await world.readOrder(pair.orders[index]);
      const kept = order.assignedRiderId === pair.rider.id;
      if (kept !== accepted.has(index)) {
        problems.push(`offer ${index} ${kept ? 'kept without an answer' : 'taken back'}`);
      }
    }
    if ((await world.lostOrders(pair.orders)).length > 0) {
      problems.push('lost an order');
    }
    if ((await world.loadOf(pair.rider.id)) !== accepted.size) {
      problems.push('wrong load');
    }
    const name = `${steps.map(describeStep).join(', ')}, deadline (${worker} worker)`;
    return problems.map((problem) => `${name}: ${problem}`);
  }

  // Without late answers too, because a late answer could repair what the steps before it broke.
  it.each(VERSIONS.flatMap((worker) => [[worker, false] as const, [worker, true] as const]))(
    'keeps accepted offers and gives back the others, except in one known case (%s worker, late answers: %s)',
    async (worker, answersLate) => {
      const problems: string[] = [];
      for (const first of STEPS) {
        for (const second of STEPS) {
          problems.push(...(await play([first, second], worker, answersLate)));
        }
      }
      // The one gap, and why README forbids an old API next to a worker that makes batches: the old
      // API answers 200 for the second order, which is assigned already, but does not store that. The
      // order is then dispatched again at the deadline although the rider was told to have it.
      const gap = ([0, 1] as const).flatMap((offer) => {
        const other = offer === 0 ? 1 : 0;
        const name = `new accept ${offer}, old accept ${other}, deadline (${worker} worker)`;
        return [`${name}: offer ${other} taken back`, `${name}: wrong load`];
      });
      expect(problems.sort()).toEqual(gap.sort());
    },
    60_000,
  );

  it('an old worker takes a half answered batch from an offline rider completely', async () => {
    const pair = await world.offerPair([riders.pop()!]);
    expect(await run(pair, { version: 'new', action: 'accept', offer: 0 })).toBe(true);
    await oldExpire(world.prisma, pair.offers, true);
    for (const id of pair.orders) {
      expect(await world.readOrder(id)).toMatchObject({
        status: 'READY',
        assignedRiderId: null,
        dispatchStatus: 'QUEUED',
      });
    }
    expect(await world.lostOrders(pair.orders)).toEqual([]);
    expect(await world.loadOf(pair.rider.id)).toBe(0);
  });
});
