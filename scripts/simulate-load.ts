import { parseArgs } from 'node:util';
import { runSimulation } from './simulation.js';

const USAGE = `Usage: WEBHOOK_SECRET=<the API's value> npm run simulate -- [options]

Creates its own actors and orders. Never point it at a production system.

  --base-url <url>          default http://127.0.0.1:3000
  --orders <n>              default 200
  --riders <n>              default 100
  --restaurants <n>         default 10
  --customers <n>           default 50
  --capacity <n>            orders per rider, default 2
  --duration <seconds>      orders arrive over this time, default 60
  --settle <seconds>        wait for unfinished orders, default 90
  --ping <seconds>          time between rider locations, default 5
  --max-tracking-p95 <ms>   default 5000

Less uniform workloads, all off by default:
  --zones <n>               areas 3 km apart that share the actors, default 1
  --hot-percent <n>         share of all orders placed in the first area
  --spread-km <n>           customers live up to this far from the usual address
  --reject-percent <n>      offer lists that riders reject
  --ignore-percent <n>      offer lists that riders leave to expire
  --decide-each             decide about every offer on its own, not the whole list
  --cancel-percent <n>      orders the restaurant tries to cancel after READY

Exit code: 0 if every criterion was met, 1 if not, 2 if it could not run.`;

async function main(): Promise<number> {
  const { values } = parseArgs({
    options: {
      'base-url': {
        type: 'string',
        default: process.env.TOMATO_BASE_URL ?? 'http://127.0.0.1:3000',
      },
      orders: { type: 'string', default: '200' },
      riders: { type: 'string', default: '100' },
      restaurants: { type: 'string', default: '10' },
      customers: { type: 'string', default: '50' },
      capacity: { type: 'string', default: '2' },
      duration: { type: 'string', default: '60' },
      settle: { type: 'string', default: '90' },
      ping: { type: 'string', default: '5' },
      'max-tracking-p95': { type: 'string', default: '5000' },
      zones: { type: 'string', default: '1' },
      'hot-percent': { type: 'string', default: '0' },
      'spread-km': { type: 'string', default: '0' },
      'reject-percent': { type: 'string', default: '0' },
      'ignore-percent': { type: 'string', default: '0' },
      'cancel-percent': { type: 'string', default: '0' },
      'decide-each': { type: 'boolean', default: false },
      help: { type: 'boolean', default: false },
    },
  });
  if (values.help) {
    console.log(USAGE);
    return 0;
  }
  const webhookSecret = process.env.WEBHOOK_SECRET;
  if (!webhookSecret) {
    throw new Error("Set WEBHOOK_SECRET to the API's value");
  }
  const whole = (
    name: Exclude<keyof typeof values, 'help' | 'base-url' | 'decide-each'>,
  ): number => {
    const value = Number(values[name]);
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(`--${name} must be a positive whole number`);
    }
    return value;
  };

  const upTo = (name: 'spread-km' | `${string}-percent`, maximum: number): number => {
    const value = Number(values[name as keyof typeof values]);
    if (!Number.isFinite(value) || value < 0 || value > maximum) {
      throw new Error(`--${name} must be between 0 and ${maximum}`);
    }
    return value;
  };
  const scenario = {
    zones: whole('zones'),
    hotPercent: upTo('hot-percent', 100),
    spreadKm: upTo('spread-km', 5),
    rejectPercent: upTo('reject-percent', 100),
    ignorePercent: upTo('ignore-percent', 100),
    decideEach: values['decide-each'],
    cancelPercent: upTo('cancel-percent', 100),
  };
  if (scenario.zones > Math.min(whole('riders'), whole('restaurants'), whole('customers'))) {
    throw new Error('--zones must not exceed the riders, restaurants or customers');
  }
  const varied =
    scenario.zones > 1 ||
    scenario.spreadKm > 0 ||
    scenario.rejectPercent > 0 ||
    scenario.ignorePercent > 0 ||
    scenario.cancelPercent > 0;

  const report = await runSimulation({
    baseUrl: values['base-url'].replace(/\/$/, ''),
    webhookSecret,
    orders: whole('orders'),
    riders: whole('riders'),
    restaurants: whole('restaurants'),
    customers: whole('customers'),
    capacity: whole('capacity'),
    durationSeconds: whole('duration'),
    settleSeconds: whole('settle'),
    pingSeconds: whole('ping'),
    offerPollMs: 1000,
    travelMs: 2000,
    maxTrackingP95Ms: whole('max-tracking-p95'),
    ...(varied ? { scenario } : {}),
  });
  console.log(JSON.stringify(report, null, 2));
  return report.passed ? 0 : 1;
}

main().then(
  (code) => {
    process.exitCode = code;
  },
  (error: unknown) => {
    console.error(error instanceof Error ? error.message : 'The simulation could not run');
    process.exitCode = 2;
  },
);
