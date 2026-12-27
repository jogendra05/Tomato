# Architecture

Tomato is one codebase that runs as two processes. The **API** answers HTTP requests and holds the tracking streams. The **worker** does everything that must not happen inside a request: it finds riders, expires offers and publishes events.

## Components

```mermaid
flowchart LR
  clients["Customer, restaurant and rider apps"]
  provider["Payment provider"]

  subgraph api["API process"]
    http["REST routes"]
    sse["SSE tracking"]
    support["AI support"]
  end

  subgraph worker["Worker process"]
    relay["Outbox relay"]
    dispatch["Dispatch"]
    expiry["Offer expiry and cleanup"]
    tracking["Tracking relay"]
  end

  pg[("PostgreSQL: orders, offers, payments, outbox")]
  redis[("Redis: rider locations and live messages")]
  kafka[["Kafka: domain events"]]

  clients -->|"HTTPS with JWT"| http
  provider -->|"signed webhook"| http
  http -->|"one transaction: change and event"| pg
  http -->|"location ping"| redis
  support -->|"read only"| pg
  support -->|"read only"| redis
  pg -->|"unsent events"| relay
  relay --> kafka
  kafka --> dispatch
  kafka --> tracking
  dispatch -->|"nearest riders"| redis
  dispatch -->|"reserve and offer"| pg
  expiry --> pg
  tracking -->|"publish"| redis
  redis -->|"subscribe"| sse
  sse -->|"live events"| clients
```

- **PostgreSQL is the only truth.** Every rule that must never break is checked there, inside a transaction.
- **Redis** can lose its data without losing an order. Riders are back with their next ping.
- **Kafka** only carries events. They are stored in PostgreSQL first, so a Kafka outage delays work but loses nothing.

## An order from payment to delivery

1. The customer creates the order (`PLACED`). The signed webhook marks it as paid.
2. The restaurant accepts it and later marks it `READY`. That change and a `dispatch.requested` event are stored in one transaction.
3. The worker publishes the event to Kafka, receives it, and finds the nearest free rider with Redis.
4. It reserves a place on that rider and creates an offer. The rider has 30 seconds to accept; otherwise the next rider is asked.
5. While the rider moves, every ping reaches the customer over SSE with a new ETA, until `DELIVERED`.

## Order states

```mermaid
stateDiagram-v2
  [*] --> PLACED
  PLACED --> ACCEPTED: restaurant, only after payment
  ACCEPTED --> READY: restaurant, starts dispatch
  READY --> PICKED_UP: assigned rider
  PICKED_UP --> DELIVERED: assigned rider
  PLACED --> CANCELLED: customer or admin
  ACCEPTED --> CANCELLED: restaurant or admin
  READY --> CANCELLED: restaurant or admin
  DELIVERED --> [*]
  CANCELLED --> [*]
```

Every other step answers `409 INVALID_ORDER_TRANSITION`. Repeating the current state changes nothing. After pickup an order can no longer be cancelled. Payment and dispatch have their own fields (`payment_status`, `dispatch_status`), so an assigned order stays `READY` until pickup. A cancelled order that was paid gets `refund_required`.

Order creation is idempotent through a unique key on customer and `Idempotency-Key`. The same key with the same body returns the first order; with another body it answers `409`.

## Data model

Main tables and columns:

```mermaid
erDiagram
  users ||--o| user_credentials : "logs in with"
  users ||--o| customers : is
  users ||--o| restaurants : is
  users ||--o| riders : is
  restaurants ||--o{ menu_items : offers
  customers ||--o{ orders : places
  restaurants ||--o{ orders : prepares
  riders |o--o{ orders : delivers
  orders ||--|{ order_items : contains
  menu_items ||--o{ order_items : "copied into"
  orders ||--|| payments : "paid by"
  orders ||--o{ idempotency_records : "created with"
  orders ||--o{ offers : "offered in"
  riders ||--o{ offers : receives
  orders ||--o{ order_events : "history"
  orders ||--o{ delay_assessments : "delay reasons"

  users {
    uuid id PK
    enum role
    boolean is_active
  }
  user_credentials {
    uuid user_id PK
    string email UK
    string password_hash
  }
  riders {
    uuid user_id PK
    int capacity
    int active_load "0 to capacity"
  }
  orders {
    uuid id PK
    uuid customer_id FK
    uuid restaurant_id FK
    uuid assigned_rider_id FK
    enum status
    enum payment_status
    enum dispatch_status
    int total_paise
  }
  offers {
    uuid id PK
    uuid order_id FK
    uuid rider_id FK
    enum status
    timestamp expires_at
    timestamp reservation_released_at
    uuid batch_id "shared by two offers"
  }
```

Tables without foreign keys: `payment_webhook_events` (replays), `outbox_events` (events to publish) and `consumer_inbox` (events already handled).

## How is double assignment prevented?

By the database, not by timing. Three rules hold however many workers and riders act at once:

1. **One active offer per order.** A partial unique index allows only one offer in `PENDING` or `ACCEPTED` per order. A second one cannot be stored.
2. **A place is reserved with the offer, not with the acceptance.** One SQL statement picks the first free rider, raises `active_load` only if a place is free, and inserts the offer. If anything does not fit, nothing happens.
3. **Capacity is a table constraint:** `active_load >= 0 AND active_load <= capacity`.

Dispatch, accept, reject, expiry and cancellation first lock the order row and check it again under the lock. All of them lock in the same sequence, order, rider, offer, so they do not block each other for ever. A place is given back once, because `reservation_released_at` can only be set once. If Kafka delivers an event twice, `consumer_inbox` recognises it.

## What happens when a rider accepts after the timeout?

The rider gets `409 OFFER_NOT_AVAILABLE`, and the order is not theirs. The deadline is checked under the lock against the clock of the database, so a late accept fails even if the worker has not cleaned up the offer yet.

The worker marks the offer `EXPIRED`, gives the place back and asks for the next rider in one transaction. The same rider is not asked again for that order for 3 minutes. If accept and expiry happen at the same moment, the first one to get the lock wins and the other sees the result.

A rider who repeats an accept that worked gets `200` again.

## How do location writes scale?

Each rider sends one ping every 5 seconds:

| Riders online | Pings per second | Pings per day | Rows if each ping were stored |
| ------------: | ---------------: | ------------: | ----------------------------: |
|           100 |               20 |     1,728,000 |                     1,728,000 |
|         1,000 |              200 |    17,280,000 |                    17,280,000 |
|         5,000 |            1,000 |    86,400,000 |                    86,400,000 |

(Riders ÷ 5 pings per second; 17,280 pings per rider in 24 hours.)

So pings are not stored in PostgreSQL and not sent to Kafka. One Redis script handles a ping: it refuses an old `sequence`, overwrites the rider's position in the GEO index, notes the time, and publishes the position for tracking. Redis keeps one position per rider, so its size grows with riders, not with pings.

- **Nearest rider:** `GEOSEARCH` returns riders within 5 km sorted by distance. The worker drops everyone silent for more than 60 seconds, then PostgreSQL checks who has a free place.
- **Remaining cost:** by default each ping also reads the rider's account from PostgreSQL, to stop deactivated riders at once. `RIDER_STATUS_CACHE_SECONDS=60` cuts this to one read per rider and minute: at 5,000 riders about 83 per second instead of 1,000.
- **Next step for a larger system:** split positions by city. These numbers are arithmetic, not a load test.

## Choosing the rider

The nearest rider wins, with two refinements that can be switched off:

- **Surge** (`SURGE_ENABLED`): the map is divided into 2 km zones. For each zone the worker compares waiting orders with free places. If the rider's zone is under clearly more pressure than the order's zone, the rider's distance counts up to 2 km more. Riders whom their own zone needs may be left out of the first search only; the next one, 5 seconds later, takes anyone.
- **Batching** (`DISPATCH_BATCHING_ENABLED`): if a second order is waiting and one route fits both, one rider without other orders gets both offers. No meal may travel more than 2 km extra. No order waits for a partner.

The two offers of a batch are created together, or not at all, with two reserved places. After that they are independent: the rider answers each one, and accept, reject, timeout or cancellation of one does not change the other. An order whose batch offer ended is next offered alone.

## ETA

Before pickup: trip to the restaurant + 3 minutes + trip to the customer. After pickup: trip to the customer. A trip is the straight-line distance × 1.3 at 20 km/h. Without a location from the last 60 seconds there is no ETA, rather than a wrong one.

## AI support

The server reads the order once and writes every factual sentence itself. A model, if configured, only decides which of these sentences to use and may add a few fixed polite ones. Anything else discards its text, and the fixed answer is sent. The same happens when the model is slow or fails. The delay reason comes from rules that compare each stage with its expected time; operations read the results at `GET /api/ops/delays`.

## When something fails

| Failure                         | What happens                                                                                                           |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Worker crashes                  | Unsent events and offers are in PostgreSQL. A new worker continues; Kafka may need 20 to 30 seconds to hand over       |
| Kafka is down                   | Orders are still accepted. Events wait in the outbox and are sent later, without using up attempts                     |
| Redis is down                   | Pings and tracking answer `503`. Dispatch tries again every 10 seconds, and this does not count as a failed search     |
| PostgreSQL is down              | Requests answer `503`. Kafka messages wait and are not skipped                                                         |
| Rider goes silent before pickup | After 60 seconds the order goes to the next rider. After pickup the rider keeps it                                     |
| No rider is found               | Retries after 5, 15, 30, 60 and 120 seconds, and earlier if a rider becomes free nearby. Then `EXHAUSTED` and an alert |

## Trade-offs

| Decision                                      | Why                                                                                                                              | Price                                                               |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| One codebase, two processes, no microservices | One transaction can cover order, rider and offer. Simple to deploy and test                                                      | Parts cannot be scaled separately, except API and worker            |
| Kafka with an outbox table                    | Order change and event are stored together, so neither exists without the other. Kafka keeps the events of one order in sequence | More moving parts than a queue in Redis; events can arrive twice    |
| Redis GEO for locations                       | Fast overwrites and radius search, no table that grows with every ping                                                           | Locations are lost on a restart, until the next ping                |
| SSE, not WebSocket                            | Tracking only goes from server to client. SSE is plain HTTP with the normal token and simple reconnects                          | Browsers need `fetch` to send the token; riders use normal requests |
| A limited number of retries                   | An order without riders becomes visible to a person instead of circling for ever                                                 | Somebody must act: start it again or cancel it                      |
