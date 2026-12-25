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
  const whole = (name: Exclude<keyof typeof values, 'help' | 'base-url'>): number => {
    const value = Number(values[name]);
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(`--${name} must be a positive whole number`);
    }
    return value;
  };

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
