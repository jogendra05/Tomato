# Tomato: food delivery backend

A backend that takes orders, waits for payment, assigns the nearest free rider within seconds, and shows the customer the rider moving live with an ETA.

It is one TypeScript codebase and one Docker image that runs as two processes: an **API** (Express) and a **worker** (dispatch, offer expiry, event publishing). PostgreSQL holds the truth, Redis holds rider locations, and Kafka is the queue between API and worker. The design and its reasons are in [ARCHITECTURE.md](ARCHITECTURE.md).

**Live deployment:** <https://s9jyk-3000.aiccloud.online> · API documentation at <https://s9jyk-3000.aiccloud.online/docs>

## Quick start with Docker

You need Docker with Compose, `openssl`, and a PostgreSQL database. Compose starts the API, the worker, Redis and Kafka, but not PostgreSQL, because the deployment uses a managed database.

Run this in the repository. It writes a complete `.env` (replacing an existing one) and starts a disposable PostgreSQL next to the other containers:

```bash
export COMPOSE_PROJECT_NAME=tomato
cat > .env <<ENV
NODE_ENV=production
PORT=3000
DATABASE_URL=postgres://tomato:tomato@postgres:5432/tomato
DIRECT_URL=postgres://tomato:tomato@postgres:5432/tomato
JWT_SECRET=$(openssl rand -hex 32)
WEBHOOK_SECRET=whsec_aiopen_r2_test
EVAL_ACTORS_ENABLED=true
ENV

docker compose up -d redis kafka          # also creates the network tomato_tomato
docker run -d --name tomato-postgres --network tomato_tomato --network-alias postgres \
  -e POSTGRES_USER=tomato -e POSTGRES_PASSWORD=tomato -e POSTGRES_DB=tomato postgres:16

docker compose build
docker compose run --rm api npx prisma migrate deploy
docker compose up -d --wait
curl http://127.0.0.1:3000/health
```

With a managed database, skip `docker run` and set the two URLs to yours (`DATABASE_URL` pooled, `DIRECT_URL` direct). Apply the migrations before starting a new version.

## Settings

[.env.example](.env.example) lists every setting with its default. These have no default:

| Variable                     | Value                                                                        |
| ---------------------------- | ---------------------------------------------------------------------------- |
| `NODE_ENV`, `PORT`           | `production`, `3000`                                                         |
| `DATABASE_URL`, `DIRECT_URL` | PostgreSQL addresses, see above                                              |
| `REDIS_URL`, `KAFKA_BROKERS` | Compose sets both                                                            |
| `JWT_SECRET`                 | At least 32 bytes, from `openssl rand -hex 32`                               |
| `WEBHOOK_SECRET`             | `whsec_aiopen_r2_test` for the evaluation, so that its tests can sign events |

For the evaluation also set `EVAL_ACTORS_ENABLED=true`; it is `false` by default. Behind a reverse proxy, set `TRUST_PROXY_HOPS` to the number of proxies, otherwise all clients share one rate limit. The placeholder secrets in `.env.example` are refused at startup.

## Test logins

**Demo accounts**, password `tomato123`. This command creates them, or resets them if they exist:

```bash
docker compose exec api node dist/cli/seed-demo.js
```

| Email                    | Role       | Note                                            |
| ------------------------ | ---------- | ----------------------------------------------- |
| `customer@tomato.test`   | Customer   |                                                 |
| `restaurant@tomato.test` | Restaurant | At lat 19.076, lng 72.8777, with two menu items |
| `rider@tomato.test`      | Rider      | Carries up to 2 orders                          |
| `admin@tomato.test`      | Admin      | Can read all orders and `GET /api/ops/delays`   |

`POST /api/auth/login` returns the token. New accounts come from `POST /api/auth/signup`; it creates customers, restaurants and riders, but no admins, and does not verify the email address.

The password is public and one account is an admin, so do this only on a demo deployment.

**Evaluation actors:** `POST /api/eval/actors` returns ready tokens without a login:

```bash
curl -X POST http://127.0.0.1:3000/api/eval/actors -H 'Content-Type: application/json' \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":19.076,"lng":72.8777},"rider_capacity":2}'
```

## API

`GET /docs` describes every route; `GET /openapi.json` is the same contract for machines. Send `Authorization: Bearer <token>` except where noted.

| Required endpoint                             | Who                                | Notes                                                    |
| --------------------------------------------- | ---------------------------------- | -------------------------------------------------------- |
| `POST /api/orders`                            | Customer                           | Needs `Idempotency-Key`                                  |
| `POST /api/orders/:id/status`                 | Restaurant, rider, customer, admin | Only legal steps; others answer `409`                    |
| `GET /api/orders/:id`                         | The order's parties, admin         | Has `id`, `status`, `total`, ETA                         |
| `GET /api/orders/:id/track`                   | The order's parties, admin         | SSE, see below                                           |
| `POST /api/riders/:id/location`               | That rider                         | `lat`, `lng`, `sequence`; `sequence` must rise           |
| `GET /api/riders/:id/offers`                  | That rider                         | Open offers; two orders on one route can appear together |
| `POST /api/riders/:id/offers/:offerId/accept` | That rider                         | Within 30 seconds, then `409`; there is also `/reject`   |
| `POST /api/payments/webhook`                  | Payment provider, signed           | No token; checks signature, age, amount and repeats      |
| `POST /api/support/ask`                       | The order's customer, admin        | `order_id`, `question`                                   |
| `POST /api/eval/actors`                       | Evaluator                          | No token; only with `EVAL_ACTORS_ENABLED=true`           |

Also: `POST /api/auth/signup`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/restaurants/:restaurantId/menu`, `GET /api/ops/delays` (admin), `GET /health/live`, `GET /health`.

Money is in paise: `19900` is ₹199.00. Errors always have the form `{"error":{"code","message","details"},"request_id"}`.

Signing a payment webhook:

```bash
BODY='{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"<order id>","amount":19900}}'
T=$(date +%s)
SIG=$(printf '%s.%s' "$T" "$BODY" | openssl dgst -sha256 -hmac whsec_aiopen_r2_test -r | cut -d' ' -f1)
curl -X POST http://127.0.0.1:3000/api/payments/webhook -H 'Content-Type: application/json' \
  -H "X-Signature: t=$T,v1=$SIG" --data-binary "$BODY"
```

### Live tracking with SSE

`GET /api/orders/:id/track` answers with `text/event-stream`. The token goes into the `Authorization` header, never into the URL, so a browser needs `fetch` instead of `EventSource`.

| Event      | Sent                                                               |
| ---------- | ------------------------------------------------------------------ |
| `snapshot` | First, on every connection: status, rider, location and ETA        |
| `location` | For each new location of the assigned rider, with the new ETA      |
| `status`   | When the order or its rider changes                                |
| `eta`      | When the ETA changes by a minute or more, or is withdrawn (`null`) |
| Comment    | `: heartbeat` every 20 seconds                                     |

The stream ends after `DELIVERED` or `CANCELLED`, when the token expires, and when the caller may no longer see the order. After a lost connection, connect again: the new snapshot is complete.

## Feature status

| Feature                                         | Status | Code in `src/`                |
| ----------------------------------------------- | ------ | ----------------------------- |
| M1 Roles, JWT, validation, one error format     | Done   | `modules/auth`, `shared/auth` |
| M2 State machine, idempotent orders             | Done   | `modules/orders`              |
| M3 Rider locations, offline after 60 s          | Done   | `modules/riders`              |
| M4 Dispatch from a queue, 30 s offers, capacity | Done   | `modules/dispatch`, `workers` |
| M5 Live tracking and ETA                        | Done   | `modules/tracking`            |
| M6 Signed, idempotent payment webhook           | Done   | `modules/payments`            |
| M7 AI support and delay reasons                 | Done\* | `modules/support`             |
| G1 Tests for dispatch races                     | Done   | `tests/dispatch-*`            |
| G2 Simulator                                    | Done   | `scripts/simulate-load.ts`    |
| Bonus: batching, surge-aware assignment         | Done   | `modules/dispatch`            |
| Bonus: rate limiting (login, webhook, support)  | Done   | `shared/http/rate-limit.ts`   |

\* Answers come from real order data through the tools `get_order_snapshot`, `get_order_timeline`, `get_latest_rider_location` and `classify_order_delay`. A Gemini model is optional (`AI_ENABLED`, `AI_API_KEY`, `AI_MODEL`, and `AI_API_KEY_2` as a backup key). The server writes every fact itself, so a model cannot invent a status.

## Tests

Node.js 24 or newer is needed.

```bash
npm ci
npm run test:unit                # needs no database

npm run test:infra:up            # disposable PostgreSQL, Redis and Kafka in Docker
export TOMATO_TEST_DATABASE_URL=postgres://tomato:tomato@127.0.0.1:55432/tomato
export TOMATO_TEST_REDIS_URL=redis://127.0.0.1:56379
export TOMATO_TEST_KAFKA_BROKERS=127.0.0.1:59092
DATABASE_URL=$TOMATO_TEST_DATABASE_URL DIRECT_URL=$TOMATO_TEST_DATABASE_URL npm run db:migrate
npm test                         # everything
npm run test:infra:down
```

## Load simulation

Needs `npm ci` and a disposable deployment with `EVAL_ACTORS_ENABLED=true`.

```bash
export WEBHOOK_SECRET=whsec_aiopen_r2_test
npm run simulate -- --base-url http://127.0.0.1:3000                          # 200 orders, 100 riders
npm run simulate -- --base-url http://127.0.0.1:3000 --orders 300 --duration 120
```

It exits with `1` if an order had two riders, a rider had too many orders, or an order did not finish.

## AI usage log

| Phase                      | Tool                      | Used for                                                                          |
| -------------------------- | ------------------------- | --------------------------------------------------------------------------------- |
| **Planning and design**    | **ChatGPT**               | Analysing requirements, splitting the system into modules, comparing technologies |
| **Implementation (M1–M9)** | **Claude**                | Primary coding assistant, module by module                                        |
| **Quality checks**         | **Independent AI agents** | Code reviews, testing, security checks, load testing, finding edge cases          |

**Planning and design.** With ChatGPT I discussed the architecture and the trade-offs of **Kafka, Redis, PostgreSQL, event-driven architecture, concurrency and failure handling**. Before development began, I:

- **challenged design suggestions** instead of taking the first answer
- **defined the business rules**
- **set the implementation priorities and acceptance criteria**

**Implementation.** With Claude I worked through the modules one at a time. I:

- **directed the implementation** and **reviewed the generated code**
- **investigated failures** and **guided debugging and fixes**

> **My responsibility:** understand the system, make the engineering decisions, validate actual behaviour, evaluate trade-offs, and make sure the final implementation meets the requirements, **rather than blindly accepting AI-generated code**.
