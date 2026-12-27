# Tomato: food delivery backend

![TypeScript](https://img.shields.io/badge/TypeScript-3178C6?logo=typescript&logoColor=white) ![Node.js 24](https://img.shields.io/badge/Node.js%2024-5FA04E?logo=nodedotjs&logoColor=white) ![Express 5](https://img.shields.io/badge/Express%205-000000?logo=express&logoColor=white) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white) ![Redis](https://img.shields.io/badge/Redis-D82C20?logo=redis&logoColor=white) ![Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)

A backend that takes orders, waits for payment, assigns the nearest free rider within seconds, and shows the customer the rider moving live with an ETA.

It is one TypeScript codebase and one Docker image that runs as two processes: an **API** (Express) and a **worker** (dispatch, offer expiry, event publishing). PostgreSQL holds the truth, Redis holds rider locations, and Kafka is the queue between API and worker. The design and its reasons are in [ARCHITECTURE.md](ARCHITECTURE.md).

**Live deployment:** <https://s9jyk-3000.aiccloud.online> · API documentation at <https://s9jyk-3000.aiccloud.online/docs>

## Features

All seven required modules, both good-to-have items and the bonus features are complete.

**For customers, restaurants and riders**

| Feature                | What it does                                                                                                                                                                                           | Code                               |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------- |
| **Accounts and roles** | Sign-up and login with JWT for customers, restaurants, riders and admins. Only an admin can see other people's orders.                                                                                 | [`auth`](src/modules/auth)         |
| **Orders**             | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, or `CANCELLED`. Wrong steps are refused, and a repeated request never creates a second order.                                                     | [`orders`](src/modules/orders)     |
| **Rider locations**    | Late or repeated pings never replace a newer position. A rider silent for 60 seconds gets no new offers.                                                                                               | [`riders`](src/modules/riders)     |
| **Automatic dispatch** | Offers a ready order to a nearby free rider, who has 30 seconds to accept before the next one is asked. An order never gets two riders, and a rider never gets too many orders.                        | [`dispatch`](src/modules/dispatch) |
| **Live tracking**      | The customer sees the rider move, with an ETA, through one open connection (SSE) instead of asking again and again.                                                                                    | [`tracking`](src/modules/tracking) |
| **Payments**           | Signed webhook. Forged, old and repeated messages are refused, and a restaurant can accept only a paid order.                                                                                          | [`payments`](src/modules/payments) |
| **AI support**         | Answers "Where is my order?" and "Why is it late?" from real order data. Gemini picks which facts answer the question, but the server writes them, so it cannot invent a status. Works without AI too. | [`support`](src/modules/support)   |

**Beyond the basics**

| Feature                          | What it does                                                                                        | Code                                                |
| -------------------------------- | --------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| **Order batching** (bonus)       | One rider gets two orders when one route fits both and no meal travels more than 2 km extra.        | [`dispatch`](src/modules/dispatch)                  |
| **Surge-aware dispatch** (bonus) | Keeps riders in busy zones instead of always taking the nearest one.                                | [`selection.ts`](src/modules/dispatch/selection.ts) |
| **Rate limiting** (bonus)        | Protects login, the webhook and AI support from floods.                                             | [`rate-limit.ts`](src/shared/http/rate-limit.ts)    |
| **Race tests**                   | Many riders and orders compete at the same moment, on real PostgreSQL, Redis and Kafka.             | [`tests`](tests)                                    |
| **Load simulator**               | Plays hundreds of orders from payment to delivery and checks every rule.                            | [`simulate-load.ts`](scripts/simulate-load.ts)      |
| **Built for failures**           | Events are saved with the order, so a Kafka outage or a worker crash delays work but loses nothing. | [`workers`](src/workers)                            |

**Load test:** 300 orders in 2 minutes with 100 simulated riders, on one laptop.

|   Delivered    | Orders with two riders | Riders over capacity |       Ready to first offer       | API response (95% of requests) |
| :------------: | :--------------------: | :------------------: | :------------------------------: | :----------------------------: |
| **300 of 300** |         **0**          |        **0**         | **0.3 s** typical, 0.6 s at most |        **under 25 ms**         |

## How it works

```mermaid
flowchart TB
  apps["Customer, restaurant<br/>and rider apps"]
  pay["Payment provider"]
  api["API<br/>Express, JWT, SSE"]
  worker["Worker<br/>dispatch, offer expiry"]
  pg[("PostgreSQL<br/>orders, offers, events")]
  kafka[["Kafka<br/>event queue"]]
  redis[("Redis<br/>rider locations")]
  ai["Gemini<br/>optional"]

  apps -->|"(1) order, status, location"| api
  pay -->|"(2) signed webhook"| api
  api -->|"(3) change and event,<br/>one transaction"| pg
  pg -->|"(4) new events"| kafka
  kafka -->|"(5) order is ready"| worker
  worker -->|"(6) find nearest riders"| redis
  worker -->|"(7) reserve rider, create offer"| pg
  api <-->|"(8) locations,<br/>live updates"| redis
  api -->|"(9) live tracking, ETA"| apps
  api -.->|"support questions"| ai
```

- The customer orders, the signed webhook confirms the payment, and the restaurant accepts and marks the order `READY`.
- The order change and its event are saved together in PostgreSQL, so a Kafka outage delays work but loses nothing.
- The worker finds the nearest free rider and makes an offer. After 30 seconds without an answer, the next rider is asked. If no rider is free, it searches again every 5 seconds, and riders who missed or rejected the order can be asked again after a minute. New orders go first.
- Every location ping from the rider reaches the customer live, with a new ETA, until `DELIVERED`.

## Quick start with Docker

You need Docker with Compose, `openssl`, and a PostgreSQL database. Compose starts the API, the worker, Redis and Kafka, but not PostgreSQL, because the deployment uses a managed database.

Run this in the repository. It writes a complete `.env` (replacing an existing one) and starts a disposable PostgreSQL next to the other containers:

```bash
export COMPOSE_PROJECT_NAME=tomato
cat > .env <<ENV
NODE_ENV=production
PORT=3000
DATABASE_URL=postgres://tomato:tomato@postgres:5432/tomato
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

With a managed database, skip `docker run` and set `DATABASE_URL` to its address. Apply the migrations before starting a new version.

## Settings

[.env.example](.env.example) lists every setting with its default. These have no default:

| Variable                     | Value                                                                        |
| ---------------------------- | ---------------------------------------------------------------------------- |
| `NODE_ENV`, `PORT`           | `production`, `3000`                                                         |
| `DATABASE_URL`               | PostgreSQL address, see above                                                |
| `REDIS_URL`, `KAFKA_BROKERS` | Compose sets both                                                            |
| `JWT_SECRET`                 | At least 32 bytes, from `openssl rand -hex 32`                               |
| `WEBHOOK_SECRET`             | `whsec_aiopen_r2_test` for the evaluation, so that its tests can sign events |

For the evaluation also set `EVAL_ACTORS_ENABLED=true`; it is `false` by default. Behind a reverse proxy, set `TRUST_PROXY_HOPS` to the number of proxies, otherwise all clients share one rate limit. The placeholder secrets in `.env.example` are refused at startup.

## Test logins

**Demo accounts**, password `tomato123`. They are ready to use on the live deployment. On your own deployment, this command creates them, or resets them if they exist:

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

| Required endpoint                             | Who                                | Notes                                                     |
| --------------------------------------------- | ---------------------------------- | --------------------------------------------------------- |
| `POST /api/orders`                            | Customer                           | Needs `Idempotency-Key`; only `restaurant_id` is required |
| `POST /api/orders/:id/status`                 | Restaurant, rider, customer, admin | Only legal steps; others answer `409`                     |
| `GET /api/orders/:id`                         | The order's parties, admin         | Has `id`, `status`, `total`, ETA                          |
| `GET /api/orders/:id/track`                   | The order's parties, admin         | SSE, see below                                            |
| `POST /api/riders/:id/location`               | That rider                         | `lat`, `lng`; optional `sequence`, which must rise        |
| `GET /api/riders/:id/offers`                  | That rider                         | Open offers; two orders on one route can appear together  |
| `POST /api/riders/:id/offers/:offerId/accept` | That rider                         | Within 30 seconds, then `409`; there is also `/reject`    |
| `POST /api/payments/webhook`                  | Payment provider, signed           | No token; checks signature, age, amount and repeats       |
| `POST /api/support/ask`                       | The order's customer, admin        | `order_id`, `question`                                    |
| `POST /api/eval/actors`                       | Evaluator                          | No token; only with `EVAL_ACTORS_ENABLED=true`            |

Also: `POST /api/auth/signup`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/restaurants/:restaurantId/menu`, `GET /api/ops/delays` (admin), `GET /health/live`, `GET /health`.

Money is in paise: `19900` is ₹199.00. Errors always have the form `{"error":{"code","message","details"},"request_id"}`.

**Rate limits.** Above a limit the answer is `429 RATE_LIMITED` with a `Retry-After` header:

| What                       | Limit per minute | Counted per | Setting                         |
| -------------------------- | ---------------- | ----------- | ------------------------------- |
| Sign-up and login together | 120              | IP address  | `AUTH_RATE_LIMIT_PER_MINUTE`    |
| Payment webhook            | 1,200            | IP address  | `WEBHOOK_RATE_LIMIT_PER_MINUTE` |
| `POST /api/eval/actors`    | 60               | IP address  | `EVAL_RATE_LIMIT_PER_MINUTE`    |
| `POST /api/support/ask`    | 30               | User        | `SUPPORT_RATE_LIMIT_PER_MINUTE` |

The webhook limit is high on purpose, so that a rush of real payments is never refused. Orders, location pings, offers and tracking have no limit.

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

## AI support settings

A Gemini model is optional: set `AI_ENABLED`, `AI_API_KEY` and `AI_MODEL`, and `AI_API_KEY_2` as a backup key. Answers use four tools: `get_order_snapshot`, `get_order_timeline`, `get_latest_rider_location` and `classify_order_delay`.

## Tests

Node.js 24 or newer is needed.

```bash
npm ci
npm run test:unit                # needs no database

npm run test:infra:up            # disposable PostgreSQL, Redis and Kafka in Docker
export TOMATO_TEST_DATABASE_URL=postgres://tomato:tomato@127.0.0.1:55432/tomato
export TOMATO_TEST_REDIS_URL=redis://127.0.0.1:56379
export TOMATO_TEST_KAFKA_BROKERS=127.0.0.1:59092
DATABASE_URL=$TOMATO_TEST_DATABASE_URL npm run db:migrate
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

| Phase                   | Tool                      | Used for                                                                          |
| ----------------------- | ------------------------- | --------------------------------------------------------------------------------- |
| **Planning and design** | **ChatGPT**               | Analysing requirements, splitting the system into modules, comparing technologies |
| **Implementation**      | **Claude**                | Primary coding assistant, module by module                                        |
| **Quality checks**      | **Independent AI agents** | Code reviews, testing, security checks, load testing, finding edge cases          |

**Planning and design.** With ChatGPT I discussed the architecture and the trade-offs of **Kafka, Redis, PostgreSQL, event-driven architecture, concurrency and failure handling**. Before development began, I:

- **challenged design suggestions** instead of taking the first answer
- **defined the business rules**
- **set the implementation priorities and acceptance criteria**

**Implementation.** With Claude I worked through the modules one at a time. I:

- **directed the implementation** and **reviewed the generated code**
- **investigated failures** and **guided debugging and fixes**

> **My responsibility:** understand the system, make the engineering decisions, validate actual behaviour, evaluate trade-offs, and make sure the final implementation meets the requirements, **rather than blindly accepting AI-generated code**.
