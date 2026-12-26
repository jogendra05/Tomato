import { describe, expect, it } from 'vitest';
import {
  runSimulation,
  type SimulationOptions,
  type SimulationReport,
} from '../scripts/simulation.js';
import { runSimulator, startFakeApi, type FakeBehaviour } from './helpers/fake-api.js';

const SECRET = 'fake-api-webhook-secret';

/** G3-10: the simulator must notice a backend that breaks its promises. */
describe('simulator verdict', () => {
  async function simulate(
    behaviour: FakeBehaviour,
    overrides: Partial<SimulationOptions> = {},
  ): Promise<SimulationReport> {
    const api = await startFakeApi(behaviour, SECRET);
    try {
      return await runSimulation({
        baseUrl: api.url,
        webhookSecret: SECRET,
        orders: 4,
        riders: 4,
        restaurants: 1,
        customers: 2,
        capacity: 1,
        durationSeconds: 0.2,
        settleSeconds: 2,
        pingSeconds: 0.1,
        offerPollMs: 30,
        travelMs: 150,
        maxTrackingP95Ms: 1000,
        ...overrides,
      });
    } finally {
      await api.close();
    }
  }

  it('passes a correct backend and counts what happened', async () => {
    const report = await simulate('correct');
    expect(report.violations).toEqual([]);
    expect(report.passed).toBe(true);
    expect(report.orders).toEqual({
      requested: 4,
      created: 4,
      paid: 4,
      accepted: 4,
      ready: 4,
      assigned: 4,
      picked_up: 4,
      delivered: 4,
      failed: 0,
      pending: 0,
    });
    expect(report.tracking).toMatchObject({ streams: 4, saw_delivered: 4, closed_by_server: 4 });
    expect(report.first_offer_ms.count).toBe(4);
    // Measured from READY to the offer, not from the start of the run.
    expect(report.first_offer_ms.max).toBeLessThan(report.duration_ms / 2);
    expect(report.errors).toEqual({});
  });

  it.each<[FakeBehaviour, RegExp]>([
    ['double-assignment', /assigned to more than one rider/],
    ['over-capacity', /exceeded their capacity [1-9]/],
    ['wrong-rider', /a rider who did not accept them/],
    ['location-after-delivery', /[1-9]\d* rider locations were sent after the delivery/],
    ['no-locations', /never saw a rider location/],
    ['backward-status', /repeated or went backward/],
    ['silent-delivery', /0 of 4 customers saw the delivery/],
    ['stream-stays-open', /0 of 4 streams were closed/],
    ['never-offers', /4 orders did not finish in time/],
    ['failing-pings', /requests got a server error/],
  ])(
    'fails a backend with %s',
    async (behaviour, violation) => {
      const report = await simulate(behaviour);
      expect(report.passed).toBe(false);
      expect(report.violations.join('\n')).toMatch(violation);
    },
    10_000,
  );

  describe('with every order cancelled by its restaurant', () => {
    // Longer than the simulator waits before it cancels, so no rider has picked up by then.
    const cancelling = { travelMs: 4200, scenario: { cancelPercent: 100 } };

    it('passes a correct backend', async () => {
      const report = await simulate('correct', cancelling);
      expect(report.violations).toEqual([]);
      expect(report.orders).toMatchObject({ requested: 4, delivered: 0, failed: 0, pending: 0 });
      expect(report.scenario).toMatchObject({
        cancelled: 4,
        cancellations_undone: 0,
        accepted_after_cancel: 0,
      });
    }, 20_000);

    it.each<[FakeBehaviour, RegExp]>([
      ['undone-cancellation', /4 cancelled orders or their streams did not end as cancelled/],
      ['cancelled-stream-stays-open', /4 cancelled orders or their streams did not end/],
      ['offers-cancelled-order', /[1-4] offers were accepted after the order was cancelled/],
      ['location-after-cancellation', /[1-9]\d* rider locations were sent after .*cancellation/],
    ])(
      'fails a backend with %s',
      async (behaviour, violation) => {
        const report = await simulate(behaviour, cancelling);
        expect(report.passed).toBe(false);
        expect(report.violations.join('\n')).toMatch(violation);
      },
      20_000,
    );
  });

  it('fails at once, with the reason, when every payment is refused', async () => {
    const report = await simulate('correct', { webhookSecret: 'wrong', settleSeconds: 30 });
    expect(report.passed).toBe(false);
    expect(report.duration_ms).toBeLessThan(10_000);
    expect(report.orders).toMatchObject({ created: 4, paid: 0, delivered: 0, failed: 4 });
    expect(report.errors).toMatchObject({ 'payment webhook: HTTP 401 UNAUTHORIZED': 4 });
  });

  it('reports the verdict with the exit code', async () => {
    const small = { orders: 2, riders: 2, restaurants: 1, customers: 1, duration: 1, settle: 1 };
    const api = await startFakeApi('never-offers', SECRET);
    try {
      const [failed, refused] = await Promise.all([
        runSimulator(api.url, SECRET, small),
        runSimulator(api.url, 'wrong', small),
      ]);
      for (const run of [failed, refused]) {
        expect(run.code).toBe(1);
        expect(JSON.parse(run.stdout)).toMatchObject({ passed: false });
      }
    } finally {
      await api.close();
    }
    const unreachable = await runSimulator('http://127.0.0.1:1', SECRET, small);
    expect(unreachable.code).toBe(2);
    expect(unreachable.stderr).toContain('Could not create actors');
    expect((await runSimulator(api.url, SECRET, { orders: 0 })).code).toBe(2);
  }, 30_000);
});
