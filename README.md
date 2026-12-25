# Tomato Backend

Modular monolith for the Tomato food-delivery backend. One codebase and one image run two processes:

- **API** — Express HTTP server (`src/api.ts`)
- **Worker** — background process (`src/worker.ts`)

PostgreSQL is the durable source of truth and is provided by managed Prisma Postgres. Redis holds ephemeral rider location state. Kafka transports asynchronous events. This repository does not run a local PostgreSQL container in the VM Compose stack.

M1 delivers the foundation: project skeleton, configuration, shared HTTP primitives, Prisma schema and migration files, Redis/Kafka client adapters, health checks, and the Compose skeleton. M2 adds JWT authentication and the evaluator actor hook. M3 adds menu reads, idempotent order creation, the order state machine, and the payment webhook. M4 adds rider location ingestion in Redis. A pre-M5 hardening pass bulk-creates evaluator actors, restricts JWTs to HS256 with expiry and UUID subjects, hides order status from unrelated actors, bounds Redis GEO latitudes and order totals, and maps dependency failures separately from unexpected errors. M5 starts the worker outbox relay: it bootstraps the domain Kafka topics, claims due unpublished rows, publishes them, and marks them published only after acknowledgement. M6 consumes `dispatch.requested`, offers nearby fresh riders, and exposes offer list/accept/reject routes. M7 adds authorized SSE tracking, computed ETA, and a Kafka tracking relay. M8 adds customer support answers grounded in order tools, delay classification, and an optional Gemini adapter with deterministic fallback.

## Prerequisites

- Node.js 24+
- npm
- Docker Engine and the Compose plugin, if you start Redis and Kafka locally
- Prisma Postgres connection strings when you are ready to apply migrations

## Environment

Copy the example file and replace placeholders. Never commit a real `.env` file.

```bash
cp .env.example .env
```

Required at API and worker startup:

- `NODE_ENV`
- `PORT`
- `DATABASE_URL` — Prisma Postgres **pooled** URL for runtime queries
- `DIRECT_URL` — Prisma Postgres **direct** URL for migrations
- `REDIS_URL`
- `KAFKA_BROKERS`
- `JWT_SECRET` — at least 32 bytes, for example from `openssl rand -hex 32`
- `WEBHOOK_SECRET` — evaluator deployments must use the value given in the brief; at least 16 bytes outside tests

The process fails fast with a safe error if required variables are missing or invalid. Secret values are not printed. The placeholder secrets in `.env.example` are rejected, so replace both before starting.

If a reverse proxy sits in front of the API, set `TRUST_PROXY_HOPS` to the number of proxies. Otherwise every client shares one rate limit.

## Install and build

```bash
npm install
npx prisma generate
npm run build
```

Useful scripts:

```bash
npm run typecheck
npm run lint
npm run dev:api
npm run dev:worker
npm run start:api
npm run start:worker
```

## Migrations

M1 writes the schema and `prisma/migrations/20261222110000_init/migration.sql`. Apply migrations only after `DATABASE_URL` and `DIRECT_URL` are configured. The init migration was verified with `prisma migrate deploy` against a disposable local Postgres used only for testing.

When a database is available:

```bash
npx prisma migrate deploy
```

Use the direct URL for migrate/Studio/`pg_dump`. Runtime API and worker processes use the pooled `DATABASE_URL`. Do not use `prisma db push` as the deployment migration strategy.

## Create an admin

There is no HTTP route for creating admins. After migrating and building:

```bash
npm run admin:create -- --token-file ./admin.token
```

This creates an `ADMIN` account and writes its access token to a new file that only you can read. The token is never printed and expires after `JWT_TTL_SECONDS`. To issue another token for the same admin, add `--user-id <admin-id>`. Delete the file when you no longer need it.

In Docker, write the file to `/tmp` inside the container:

```bash
docker compose exec api node dist/cli/create-admin.js --token-file /tmp/admin.token
```

## Start API and worker locally

Configure `.env`, then:

```bash
npm run dev:api
npm run dev:worker
```

The API listens on `PORT` and currently serves:

- `GET /health/live` — process liveness; does not check PostgreSQL, Redis, or Kafka
- `GET /health/ready` — returns `503` if a required dependency is unavailable
- `POST /api/eval/actors` — evaluator actor hook; enabled only when `EVAL_ACTORS_ENABLED=true`. Disabled requests return `404 EVAL_HOOK_DISABLED`.
- `GET /api/restaurants/:restaurantId/menu` — active menu items with integer paise prices
- `POST /api/orders` — customer order create; requires `Idempotency-Key`; server prices from menu snapshots
- `GET /api/orders/:id` — authorized order read; `eta_minutes` and `estimated_delivery_at` are null unless an assigned rider has a fresh location
- `GET /api/orders/:id/track` — authorized SSE stream; send the JWT in `Authorization`, never in the query string
- `POST /api/orders/:id/status` — legal lifecycle transitions; unpaid accept returns `409 PAYMENT_REQUIRED`
- `POST /api/payments/webhook` — HMAC-SHA256 over the exact raw body; duplicate event IDs return `409 WEBHOOK_REPLAYED`
- `POST /api/riders/:id/location` — rider location ping; latitude must be within Redis GEO `[-85.05112878, 85.05112878]`; duplicate or lower `sequence` returns `409 STALE_LOCATION_UPDATE`
- `GET /api/riders/:id/offers` — pending unexpired offers for the authenticated rider
- `POST /api/riders/:id/offers/:offerId/accept` — accept a pending offer; success status `ASSIGNED`
- `POST /api/riders/:id/offers/:offerId/reject` — reject a pending offer and release capacity once
- `POST /api/support/ask` — customer support for the caller's own order; admin may ask about any order
- `GET /api/ops/delays` — admin delay assessments with `reason_code`, `from`, `to`, and pagination
- `GET /openapi.json` — OpenAPI document for the implemented routes
- `GET /docs` — the same contract as a readable page: authentication, parameters, responses, and schemas

Money is integer paise. `19900` means ₹199.00.

The worker validates configuration, logs startup, starts offer expiry and maintenance, joins the dispatch and tracking consumers, then runs the outbox relay until `SIGTERM` or `SIGINT`. Shutdown is idempotent: repeated signals do not double-disconnect Prisma, Redis, or Kafka. If Kafka is temporarily unreachable, the worker stays alive and retries; offers still expire. It creates its two topics before starting consumers, so a new broker needs no manual setup.

## Resend undelivered events

The worker logs `Outbox has undelivered events` when events were dead-lettered. After fixing the cause:

```bash
npm run outbox:redrive -- --dry-run
npm run outbox:redrive
```

Add `--event-id <id>` to resend one event, or `--event-type <type>` to limit the selection. Consumers skip events they already handled, so repeating this is safe.

## Docker Compose

Compose starts `api`, `worker`, `redis`, and a single-node KRaft `kafka` broker. There is no `postgres` service.

```bash
docker compose up --build
```

Redis and Kafka stay on the private Compose network. Only the API HTTP port is published.

Kafka is configured with `KAFKA_LOG_DIRS=/var/lib/kafka/data` so broker logs persist on the `kafka-data` volume across container recreation. The Redis client reconnects automatically with a capped delay; after Redis returns, `GET /health/ready` can succeed without restarting the API.

The API and worker containers still need `DATABASE_URL`, `DIRECT_URL`, `JWT_SECRET`, and `WEBHOOK_SECRET` from `.env` or the host environment.

## Tests

| Command                    | Runs                                    | Needs                            |
| -------------------------- | --------------------------------------- | -------------------------------- |
| `npm run test:unit`        | Unit and process tests                  | Nothing                          |
| `npm run test:integration` | Integration, concurrency, and e2e tests | PostgreSQL, Redis, Kafka, Docker |
| `npm test`                 | Both                                    | Same as integration              |

Integration tests fail, rather than skip, when infrastructure is missing. To start disposable infrastructure:

```bash
npm run test:infra:up
export TOMATO_TEST_DATABASE_URL=postgres://tomato:tomato@127.0.0.1:55432/tomato
export TOMATO_TEST_REDIS_URL=redis://127.0.0.1:56379
export TOMATO_TEST_KAFKA_BROKERS=127.0.0.1:59092
DATABASE_URL=$TOMATO_TEST_DATABASE_URL DIRECT_URL=$TOMATO_TEST_DATABASE_URL npm run db:migrate
npm test
npm run test:infra:down
```

Never point these variables at a shared or production database.

## Health and errors

Error responses use this shape:

```json
{
  "error": {
    "code": "INTERNAL_ERROR",
    "message": "An unexpected error occurred.",
    "details": []
  },
  "request_id": "a-unique-request-id"
}
```

`GET /health/live` succeeds even if the database is down. `GET /health/ready` checks PostgreSQL, Redis, and Kafka and does not crash the process when a dependency is unavailable.

## Database usage

Prisma Postgres Free stops the database after 200,000 SQL statements in a month, and `BEGIN` and `COMMIT` count. Measured locally with default settings:

| Activity                             | Statements                        |
| ------------------------------------ | --------------------------------- |
| Idle worker                          | about 2,500 a day, 74,000 a month |
| One order, from creation to delivery | about 110 (API 78, worker 32)     |
| One location ping                    | 1                                 |
| 100 riders pinging every 5 seconds   | 72,000 an hour                    |

Location pings therefore use up the free quota within hours. `RIDER_STATUS_CACHE_SECONDS=60` cuts them to one statement per rider and minute, but a deactivated rider can then keep sending pings for up to a minute. Raising `WORKER_IDLE_POLL_SECONDS` lowers idle use further.

With the default 5 API connections, 300 orders in two minutes at a 20 ms database round trip are close to the limit: all were delivered in every local run, but on a busy machine requests queued for several seconds. At 40 ms some requests failed with `503`. Raise `API_DB_CONNECTION_LIMIT` within the limit of your database plan; at 40 ms, 10 connections were enough.

## Current limitations

- `GET /docs` is a static page, not an interactive Swagger UI. The machine-readable contract is `GET /openapi.json`.
- A deactivated account can still read its own data until its token expires. A rider deactivated after pickup cannot complete the delivery until reactivated.
- Rate limits are held in API memory, so they reset on restart and assume one API replica.
- `npm audit` reports four high findings in the Prisma CLI. The running API and worker do not load those packages.
- Support answers use scoped tools and deterministic fallback when `AI_ENABLED=false`. Gemini is used only when `AI_ENABLED=true`, `AI_PROVIDER=gemini`, and `AI_API_KEY` is set. Live Gemini calls were not verified in this workspace because no API key was configured.
- After a worker crash, Kafka may take about 20–30 seconds to expire the previous consumer before dispatch and tracking resume. The worker stays alive and retries join.
- `scripts/simulate-load.ts` drives a bounded public-HTTP workload. Defaults are 12 orders and 8 riders; raise `--orders` and `--riders` for larger runs. Set `WEBHOOK_SECRET` to the API's value first, otherwise its payment webhooks are rejected with `401`.
- SSE tracking uses `GET /api/orders/:id/track`. The stream starts with a `snapshot`, then `location`, `status`, and `eta` events, plus heartbeat comments. Reconnect always starts with a fresh snapshot.
- Rider location is stored in Redis only. A ping older than 60 seconds is stale for later dispatch eligibility. Latitudes outside the Redis GEO range are rejected with `422`.
- `POST /api/eval/actors` and M3 order/payment routes require a migrated database. Integration tests need disposable infrastructure; see Tests above.
- M5 publishes outbox rows to `tomato.domain-events.v1`. M6 consumes `dispatch.requested`. M7 consumes order status events and fans them out to SSE through Redis Pub/Sub. Integration tests that exercise Kafka use a host-reachable broker; application Compose still keeps Kafka on the private network.
- Payment success never queues dispatch. Restaurant `READY` writes exactly one `dispatch.requested` outbox row.
- Application Compose still has no PostgreSQL service. The init migration was verified with `prisma migrate deploy` against a disposable local Postgres used only for testing. Do not use `prisma db push`.
