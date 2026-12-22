# Blinkut Flash Sale: Architecture

This file is the living architecture record of the repository. It is updated with every completed task: the implementation status, the affected sections and diagrams, and a change-log entry land in the same commit as the task's changes. Anything not listed as built in [Implementation status](#implementation-status) is planned design, not running code.

## Purpose and system overview

Blinkut runs 500 dark stores and drops 50,000 units of 20 hot products at 20:00 on festival night. The backend must survive that spike with zero oversell, keep checkout working at 3,000+ requests per second, and show stock in the app that lags the shelves by seconds.

The platform is a Python 3.13 monorepo of six services (FastAPI, Pydantic v2, Granian with uvloop, orjson, asyncpg, no ORM):

- Postgres 18 is the source of truth, with one database and role per service.
- Redis 8 holds the listing cache, rate limits and the waiting room.
- Redpanda (Kafka API) carries all events. Services write events to an outbox table in the same transaction as the state change, and a relay publishes them.
- Caddy is the TLS gateway. Everything runs with Docker Compose on one Azure VM (`Standard_D8as_v5`, Ubuntu 24.04) behind a DuckDNS hostname.
- A Next.js Web_UI is deployed on Vercel and calls the public API.

The design makes the common flash-sale answers ("sold out", "slow down") nearly free and the rare answer ("you got it") strictly correct. Stock decisions are serialized per SKU by a Postgres row lock, and each replica batches concurrent reservations for one SKU into one database call.

The public HTTP contract is fixed by the hackathon brief:

| Endpoint | Owner |
|---|---|
| `GET /api/stores/:storeId/products` | Catalog |
| `POST /api/cart/reserve` | Inventory |
| `POST /api/checkout` with `Idempotency-Key` | Checkout |
| `POST /api/payments/webhook` with `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` | Checkout |
| `GET /api/orders/:id` | Checkout |
| `POST /api/eval/setup` (plus `GET /api/eval/stats`) | Inventory |

The webhook secret on the deployment is `whsec_aiopen_r2_test`, the only secret allowed in the repository.

### Consistency model

- **Inventory (strong):** reserve, confirm, release, expire and re-seed all take the SKU's `inventory` row lock, so decisions are linearizable per SKU. Database `CHECK` constraints enforce `available >= 0` and `available + held + confirmed = total`.
- **Across services (eventual, effectively once):** state changes and their events commit together through the outbox. Delivery is at least once. Consumers dedupe through an inbox table or version guards, so each event has its effect once.
- **Read model (bounded staleness, monotonic per SKU):** every inventory event carries a full stock snapshot with `aggregate_version`. The catalog projector applies a snapshot only if its version is higher. Target staleness is under 2 s at p95.
- **Saga (no isolation, with compensations):** the `PENDING_PAYMENT` status of the order and of the reservation act as semantic locks. Every failure path has a compensation: release, cancel intent or refund.

## Architecture diagrams

All diagrams show the target design. See [Implementation status](#implementation-status) for what exists today.

### Containers, data stores and calls

```mermaid
flowchart LR
  subgraph External
    UI["Web_UI (Vercel)"]
    K6["k6 / graders"]
    OPR["Operator / MCP client"]
  end

  GW["gateway (Caddy)<br/>TLS, routing, CORS,<br/>blocks /internal/*"]
  UI --> GW
  K6 --> GW
  OPR --> GW

  subgraph APIs
    CAT["catalog-api x2"]
    INV["inventory-api x3"]
    CHK["checkout-api x2"]
    NOT["notifier x1"]
    OPS["ops-copilot x1"]
    PAY["payment-mock x1"]
  end

  subgraph Workers
    INVW["inventory-worker x2<br/>relay, sweeper,<br/>command consumer, admission ticker"]
    CHKW["checkout-worker x2<br/>relay, saga consumer,<br/>saga action runner"]
    PROJ["catalog-projector x1"]
  end

  GW --> CAT
  GW --> INV
  GW --> CHK
  GW --> NOT
  GW --> OPS
  GW --> GRAF["grafana"]

  CHK -- "attach (Service_Token)" --> INV
  CHK -- "intents, cancel, refunds" --> PAY
  CHKW -- "intents, cancel, refunds" --> PAY
  PAY -- "signed webhook" --> CHK

  subgraph Data
    PGI[("Postgres: inventory")]
    PGK[("Postgres: checkout")]
    PGC[("Postgres: catalog")]
    PGP[("Postgres: payments")]
    PGN[("Postgres: notifier")]
    RDS[("Redis")]
    RP[("Redpanda")]
  end

  INV --> PGI
  INV --> RDS
  INVW --> PGI
  INVW --> RDS
  CHK --> PGK
  CHKW --> PGK
  CAT --> PGC
  CAT --> RDS
  PROJ --> PGC
  PROJ --> RDS
  PAY --> PGP
  NOT --> PGN

  INVW <--> RP
  CHKW <--> RP
  RP --> PROJ
  RP --> NOT
  OPS -- "DLQ list, replay" --> RP

  OPS --> PROM[("Prometheus")]
  OPS --> LOKI[("Loki")]
```

Only two synchronous calls cross service boundaries: checkout → inventory attach and checkout → payment-mock. Everything else goes through Redpanda.

### Event flows

```mermaid
flowchart LR
  subgraph inventory
    IO[("outbox")] --> IR["relay (inventory-worker)"]
    ICC["command consumer"]
  end
  subgraph checkout
    KO[("outbox")] --> KR["relay (checkout-worker)"]
    KSC["saga consumer"]
  end

  IR --> TEV["inventory.events.v1"]
  IR --> TCAT["inventory.catalog.v1"]
  KR --> TCMD["inventory.commands.v1"]
  KR --> TORD["checkout.orders.v1"]

  TCMD --> ICC
  TEV -- "has_order=1" --> KSC
  TEV --> PROJ["catalog-projector"]
  TCAT --> PROJ
  TEV -- "reservation.expired" --> NOTI["notifier (group notifier)"]
  TORD --> NOTI
  TEV -- "reservation.confirmed" --> RST["notifier (group restock)"]

  PROJ --> RM[("catalog read model + Redis L2")]
  PROJ -- "pub/sub catalog:events:{store}" --> SSE["catalog-api L1 invalidation, SSE"]
```

Failed messages go to `<topic>.dlq` after retries; Ops_Copilot and the `common.dlq` CLI list and replay them.

### Reserve (hot path)

```mermaid
sequenceDiagram
  participant C as Client
  participant I as inventory-api
  participant R as Redis
  participant B as SKU batcher
  participant P as Postgres
  C->>I: POST /api/cart/reserve
  I->>I: verify Access_Token (LRU-cached claims)
  I->>R: GCRA rate limit (user, ip), one round trip
  alt flash product
    I->>I: verify Admission_Pass (HMAC, no I/O)
  end
  alt sold-out flag set (250 ms TTL)
    I-->>C: 409 SOLD_OUT, no I/O
  else
    I->>B: enqueue (user, qty, Idempotency-Key)
    alt still queued after QUEUE_BUDGET_MS
      B-->>I: 429 OVERLOADED
    else
      B->>P: SELECT inventory.reserve_batch(...), one round trip
      P-->>B: outcomes + stock snapshot
      B-->>I: result per request
    end
    I-->>C: 201 reservation, 404 or 409
  end
```

### Checkout saga

```mermaid
sequenceDiagram
  participant C as Client
  participant K as checkout-api
  participant I as inventory-api
  participant PM as payment-mock
  participant KW as checkout-worker
  participant RP as Redpanda
  participant IW as inventory-worker
  C->>K: POST /api/checkout (Idempotency-Key)
  K->>K: claim idempotency key
  K->>I: POST /internal/reservations/{id}/attach
  I-->>K: reservation details, expiry extended
  K->>K: tx: order PENDING_PAYMENT + outbox order.created
  K->>PM: create intent (Idempotency-Key = order_id), 300 ms timeout
  K-->>C: 201 PENDING_PAYMENT
  PM-->>K: signed webhook payment.succeeded (delayed, maybe duplicated)
  K->>K: tx: verify, inbox, decide, outbox confirm command
  KW->>RP: relay inventory.confirm_reservation
  RP->>IW: confirm command
  IW->>IW: tx: inbox, PENDING_PAYMENT to CONFIRMED, outbox reservation.confirmed
  IW->>RP: relay reservation.confirmed
  RP->>KW: reservation.confirmed
  KW->>KW: tx: inbox, order CONFIRMED, outbox order.confirmed
```

Compensations:

- `payment.failed` → order `FAILED` and an `inventory.release_reservation` command.
- Payment deadline passed → `RECONCILE` (query the intent). If it succeeded, continue as success. Otherwise `CANCEL_INTENT` → order `EXPIRED` and a release command. If the cancel reports the intent already succeeded, continue as success.
- `reservation.confirm_failed` after a successful payment → `REFUND` → order `REFUNDED`.
- `payment.succeeded` after `EXPIRED` or `FAILED` (late payment) → confirm command with `allow_rereserve=true`. Inventory re-reserves if stock exists (`CONFIRMED`), otherwise `confirm_failed` → refund.

Timing margins: checkout sets `deadline_at = attach_time + PAYMENT_WINDOW_S` (600 s). Inventory sets the reservation expiry to `attach_time + PAYMENT_WINDOW_S + RESERVATION_GRACE_S` (60 s more), so the checkout timeout path normally runs before the inventory sweeper can expire a paid hold.

### Order status

```mermaid
stateDiagram-v2
  [*] --> PENDING_PAYMENT
  PENDING_PAYMENT --> CONFIRMED: paid and reservation confirmed
  PENDING_PAYMENT --> FAILED: payment failed
  PENDING_PAYMENT --> EXPIRED: deadline, intent cancelled
  PENDING_PAYMENT --> REFUNDED: paid, confirm failed, refunded
  FAILED --> CONFIRMED: late success, re-reserve ok
  EXPIRED --> CONFIRMED: late success, re-reserve ok
  FAILED --> REFUNDED: late success, re-reserve failed
  EXPIRED --> REFUNDED: late success, re-reserve failed
```

`CONFIRMED` and `REFUNDED` are final. At most one refund is ever requested per order.

### Reservation status

```mermaid
stateDiagram-v2
  [*] --> HELD: reserve
  HELD --> PENDING_PAYMENT: attach (checkout)
  HELD --> RELEASED: release command
  HELD --> EXPIRED: sweeper, TTL passed
  PENDING_PAYMENT --> CONFIRMED: confirm command
  PENDING_PAYMENT --> RELEASED: release command
  PENDING_PAYMENT --> EXPIRED: sweeper, window + grace passed
  EXPIRED --> CONFIRMED: confirm with allow_rereserve, stock available
  RELEASED --> CONFIRMED: confirm with allow_rereserve, stock available
```

A stale command never releases confirmed stock. Commands that do not apply are acknowledged without change, or answered with `reservation.confirm_failed`.

## Gateway routing

| Path | Upstream |
|---|---|
| `/api/stores/*/restock-suggestions` | `notifier` |
| `/api/stores/*` | `catalog-api` |
| `/api/cart/*`, `/api/eval/*`, `/api/auth/*`, `/api/waiting-room/*` | `inventory-api` |
| `/api/checkout`, `/api/payments/webhook`, `/api/orders/*` | `checkout-api` |
| `/api/notifications` | `notifier` |
| `/api/ops/*`, `/mcp` | `ops-copilot` |
| `/grafana/*` | `grafana` (basic auth when `OPS_DASHBOARD_PASSWORD` is set) |
| `/docs/{service}`, `/openapi/{service}.json` | the service's FastAPI docs |
| `/internal/*` | 404, never routed |
| `/api/eval/*` while `EVAL_ENABLED != "true"` | 404 |

Caddy discovers Compose replicas through Docker DNS (`dynamic a <service> 8000`, `lb_policy least_conn`), sets `X-Forwarded-For`, disables buffering for SSE and handles CORS for `ALLOWED_ORIGINS`, including preflight.

## Services

Every service is a uv workspace package under `services/<name>/` with a `src/` layout, an `api` subpackage and, where needed, a worker module. Each API process listens on port 8000 and exposes `/metrics` on port 9000. Each owns one Postgres database; no service reads another service's database.

### Inventory_Service (`services/inventory`)

- **Responsibility:** source of truth for stock per store and product, reservations, `POST /api/cart/reserve`, eval hooks (`/api/eval/setup`, `/api/eval/stats`), demo login (`/api/auth/demo-login`), waiting room (`/api/waiting-room/...`), internal attach, festival seeding.
- **Processes:** `inventory-api` ×3 (`inventory.api.main:run`), `inventory-worker` ×2 (`inventory.worker.main:run`) running the outbox relay (leader), expiry sweeper (leader, safe with many instances), command consumer (group `inventory-commands`) and admission ticker (leader).
- **Owned data:** database `inventory` with `stores`, `products`, `inventory` (counters `total`, `available`, `held`, `confirmed`, `version`, `epoch`, `is_flash`, `per_user_limit`), `reservations`, `store_neighbors`, `outbox`, `inbox`. Redis keys `wr:{sku}:*` for the waiting room.
- **Produces:** `inventory.events.v1` (`reservation.created|confirmed|released|expired|confirm_failed`, `stock.adjusted`), `inventory.catalog.v1` (`store.upserted`, `product.upserted`).
- **Consumes:** `inventory.commands.v1` (`inventory.confirm_reservation`, `inventory.release_reservation`).
- **Key components:**
  - SKU batcher (`inventory.batcher.ReserveBatcher`): one queue per SKU per replica, at most one in-flight database call per SKU, batches up to 256 requests. The first request on an idle SKU goes immediately; requests still queued after `QUEUE_BUDGET_MS` get 429.
  - `inventory.reserve_batch` (PL/pgSQL): lock the SKU row, resolve idempotent replays, apply `per_user_limit`, allocate greedily in arrival order, update counters, insert reservations and one outbox row per grant, all in one round trip.
  - Sold-out flag: per replica, 250 ms TTL; refuses requests above the last seen `available` without I/O. A stale flag can cause a brief false 409 but never an oversell. Unknown SKUs are remembered for the same time and answered 404.
  - Fulfilment_Router: with `allow_nearest`, a sold-out result tries the nearest stores within `NEAREST_RADIUS_KM` (precomputed neighbors, up to 5 attempts).
  - Waiting_Room: Redis tickets and an admission pointer advanced by `ADMISSION_RATE` per second per Flash_Product. Admitted users get an Admission_Pass that the reserve handler verifies locally.
  - Attach (`POST /internal/reservations/{id}/attach`, caller `checkout`): moves a `HELD` reservation to `PENDING_PAYMENT`, sets `order_id` and extends expiry. It is idempotent for the same `order_id` and changes no stock counters.
  - Reservation transitions (PL/pgSQL): `inventory.attach_reservation`, `inventory.confirm_reservation` (with re-reserve), `inventory.release_reservation` and `inventory.expire_due`, each a single round trip that locks the reservation before the SKU and writes its result event with the snapshot.
- **Invariants:** `available + held + confirmed = total`, no negative counter, Oversell_Count 0. Lock order is always reservation rows before SKU rows, SKU rows sorted by `(store_id, product_id)`. Confirmed stock is never released by a stale command.

#### Built: schema and `inventory.reserve_batch` (task 4.1)

The migration `services/inventory/migrations/20261223000000_create_inventory.sql` creates the database schema. The SKU batcher (task 4.3) calls `inventory.reserve_batch` on behalf of `POST /api/cart/reserve` (task 4.4).

| Table | Columns and constraints |
|---|---|
| `stores` | `store_id` (PK), `name`, `lat`, `lon` (default 0), `updated_at`; `version` (default 1, added in task 4.5) |
| `products` | `product_id` (PK), `name`, `price_paise` (`>= 0`), `updated_at`; `version` (default 1, added in task 4.5) |
| `inventory` | PK `(store_id, product_id)` with FKs to `stores` and `products`; `total`, `available`, `held`, `confirmed`, `unit_price_paise` (`>= 0`), `is_flash`, `per_user_limit` (NULL = no limit), `epoch` and `version` (both start at 1), `updated_at`. Named checks `inventory_counters_non_negative` (`available`, `held`, `confirmed >= 0`) and `inventory_counters_sum` (`available + held + confirmed = total`). `fillfactor = 50` leaves room for HOT updates of hot rows |
| `reservations` | `id` (PK), `store_id`, `product_id` (FK to `inventory`), `user_id`, `qty` (`> 0`), `unit_price_paise`, `status` (enum `reservation_status`: `HELD`, `PENDING_PAYMENT`, `CONFIRMED`, `RELEASED`, `EXPIRED`), `order_id`, `epoch`, `idempotency_key`, `expires_at`, `created_at`, `updated_at` |
| `store_neighbors` | PK `(store_id, distance_km, neighbor_id)` for the Fulfilment_Router (empty until festival seeding) |
| `outbox`, `inbox` | exactly `common.outbox.OUTBOX_DDL` and `common.inbox.INBOX_DDL` |

Partial indexes on `reservations`: `reservations_due (expires_at)` over `HELD` and `PENDING_PAYMENT` (for the sweeper), unique `reservations_idem (user_id, store_id, product_id, idempotency_key)` where a key is set, and `reservations_user_sku (store_id, product_id, user_id)` over `HELD`, `PENDING_PAYMENT` and `CONFIRMED` (for the per-user limit).

Functions live in a schema named `inventory`; tables stay in `public`. The migration sets the database's default `search_path` to `public`, because the role is also named `inventory` and the default `"$user", public` would otherwise put later unqualified objects (and dbmate's `schema_migrations` lookup) into the function schema. Each function sets `search_path = public, pg_temp` itself.

`inventory.reserve_batch(p_store_id, p_product_id, p_ttl interval, p_user_ids uuid[], p_qtys integer[], p_reservation_ids uuid[], p_idempotency_keys text[], p_correlation_ids text[], p_traceparents text[])` handles one batch for one SKU in one round trip. Entry `i` is the `i`-th element of each array; the last four arrays are optional (NULL, or NULL elements). Mismatched array lengths, a NULL user id or a `qty` below 1 raise SQLSTATE `22023` and change nothing. Steps:

1. Lock the SKU row with `SELECT ... FOR UPDATE`. An unknown SKU returns no rows.
2. Replays: entries whose `(user_id, store_id, product_id, idempotency_key)` matches an existing reservation (any status, any epoch) return it as `REPLAY` and take no stock. A later entry in the same batch with the same user and key as a granted entry also returns that grant as `REPLAY`, so a duplicate can never violate the unique index and abort the batch.
3. Per-user limit (only when `per_user_limit` is set): the user's `HELD`, `PENDING_PAYMENT` and `CONFIRMED` quantity for the SKU in the current `epoch`, plus grants earlier in the same batch, plus the entry's `qty` must not exceed the limit; otherwise `LIMIT`.
4. Greedy allocation in arrival order: an entry whose `qty` fits in the remaining `available` is `GRANTED`, otherwise `SOLD_OUT`, and later smaller entries can still be granted.
5. If anything was granted: one `UPDATE` moves the granted total from `available` to `held` and bumps `version` once; reservations are inserted as `HELD` with `expires_at = now() + p_ttl`, the SKU's `epoch` and `unit_price_paise`, and the caller's `reservation_id` (else `uuidv7()`); one `reservation.created` outbox row per grant is inserted in entry order. A batch without grants writes nothing.
6. Returns one row per entry, in entry order: `ord`, `outcome` (`GRANTED`, `REPLAY`, `SOLD_OUT`, `LIMIT`), `reservation_id`, `qty`, `status`, `expires_at` (NULL for refusals) and the SKU snapshot after the batch (`total`, `available`, `held`, `confirmed`, `version`, `epoch`).

Each outbox row has topic `inventory.events.v1`, key `store_id:product_id`, `event_type` `reservation.created`, and a payload that `common.events.decode_envelope` accepts: `id` (`uuidv7()`), `source` `inventory`, `time` = transaction time, `correlation_id` from the entry (a new UUIDv7 when missing), `causation_id` null, `aggregate_id` = the key, `aggregate_version` = the post-update `version`, `schema_version` 1, and `data` `{reservation_id, store_id, product_id, user_id, qty, expires_at, stock}` with the post-update snapshot. Headers: `event_type`, `event_id`, `correlation_id`, `schema_version` `"1"`, `has_order` `"0"`, and `traceparent` when the entry has one; this is the same set `Envelope.kafka_headers()` produces.

Verified against the Compose Postgres 18.7: grants, `SOLD_OUT` with a later smaller grant, database and in-batch replays, `LIMIT` within and across batches, unknown SKU, input errors, both `CHECK` constraints, outbox payloads decoded with `decode_envelope` and matching the reservation rows, the migration's rollback and re-apply, and a repeated `migrate` run being a no-op.

#### Built: reservation transitions (task 4.2)

The migration `services/inventory/migrations/20261223000100_reservation_transitions.sql` adds the PL/pgSQL functions for every reservation state change after reserve. Each runs in the caller's transaction and does its work in one round trip. The attach endpoint (task 4.6) calls `inventory.attach_reservation`; the command consumer and expiry sweeper will call the others. Invalid arguments (missing ids, a non-positive sweep limit) raise SQLSTATE `22023`.

| Function | Locks | Effect and outcomes |
|---|---|---|
| `inventory.attach_reservation(p_reservation_id, p_order_id, p_user_id, p_hold interval)` | reservation row only | One conditional `UPDATE`: `HELD`, owned by `p_user_id` and `expires_at > now()` → `PENDING_PAYMENT`, `order_id` set, `expires_at = now() + p_hold`; outcome `ATTACHED`. Otherwise a follow-up read classifies: missing or another owner → `NOT_FOUND` (no details returned); same `order_id` and `CONFIRMED`, or `PENDING_PAYMENT` and unexpired → `ALREADY_ATTACHED` (no change); anything else → `NOT_ACTIVE`. Returns `reservation_id`, `store_id`, `product_id`, `user_id`, `qty`, `unit_price_paise`, `status`, `order_id`, `expires_at`. No stock change, no event |
| `inventory.confirm_reservation(p_reservation_id, p_order_id, p_allow_rereserve, p_correlation_id, p_causation_id, p_traceparent)` | reservation, then SKU | See the transition table below. Returns `outcome`, `reason`, `status`, `event_id` and the snapshot the event carries |
| `inventory.release_reservation(p_reservation_id, p_order_id, p_reason, p_correlation_id, p_causation_id, p_traceparent)` | reservation, then SKU | `HELD` or `PENDING_PAYMENT` → `RELEASED`, `held` → `available`, one version bump, `reservation.released` with `reason` (default `released`); outcome `RELEASED`. Other states, or a reservation attached to a different order, → `IGNORED` with no change and no event |
| `inventory.expire_due(p_limit default 500)` | due reservations (`FOR UPDATE SKIP LOCKED`), then SKU rows in `(store_id, product_id)` order | Takes up to `p_limit` `HELD` or `PENDING_PAYMENT` rows with `expires_at <= now()`, oldest first. Per SKU: one `UPDATE` returns their total quantity from `held` to `available` with one version bump, the reservations become `EXPIRED`, and one `reservation.expired` event per reservation carries the SKU's final snapshot. Returns one row per expired reservation (`reservation_id`, SKU, `user_id`, `order_id`, `qty`, `event_id`, `version`). Concurrent sweeps take disjoint sets |

Transition table of `confirm_reservation` (outcome, stock change, event):

| Reservation state | `confirm` | `confirm` with `p_allow_rereserve` |
|---|---|---|
| `PENDING_PAYMENT` (same order) | `CONFIRMED`: `held` → `confirmed`, `reservation.confirmed` with `rereserved: false` | same |
| `HELD` | `CONFIRM_FAILED` reason `not_attached`, no stock change | same |
| `CONFIRMED` (same order) | `ALREADY_CONFIRMED`, no change, no event | same |
| `EXPIRED` / `RELEASED` | `CONFIRM_FAILED` reason `expired` / `released` | `RERESERVED` when `available >= qty` and the per-user limit allows it: `available` → `confirmed`, reservation `CONFIRMED` in the current `epoch`, `reservation.confirmed` with `rereserved: true`. Otherwise `CONFIRM_FAILED` reason `sold_out` or `purchase_limit` |
| attached to another order | `CONFIRM_FAILED` reason `order_mismatch` | same |
| unknown id | `NOT_FOUND`, no event | same |

Every state change bumps the SKU `version` once and writes its event in the same transaction. A repeated command finds the target state and changes nothing more (`ALREADY_CONFIRMED`, `IGNORED`; a repeated failing confirm writes another `confirm_failed` without changing stock). `CONFIRM_FAILED` takes the SKU lock to read a consistent snapshot but leaves `version` unchanged.

Events are written by the helper `inventory.write_event(p_event_type, p_sku, p_data, ...)`: topic `inventory.events.v1`, key `store_id:product_id`, an envelope with `aggregate_version` = the SKU `version`, the given correlation id (a new UUIDv7 when missing) and causation id (the command's event id), and `data` = the payload plus `store_id`, `product_id` and `stock`. Headers match `Envelope.kafka_headers()`: `has_order` is `"1"` when `data.order_id` is set (always for confirm results, when attached for released and expired), and `traceparent` is included when given. Payloads validate against `ReservationConfirmed`, `ReservationConfirmFailed`, `ReservationReleased` and `ReservationExpired`.

Verified against Postgres 18.7 in a testcontainer: every attach outcome; confirm, repeat confirm, confirm of `HELD`, release, repeat release, release of `CONFIRMED`, confirm without and with re-reserve, re-reserve refused for `sold_out` and `purchase_limit`; expiry once and attach of an expired reservation; two overlapping sweeps in open transactions expiring disjoint sets; counters adding up after each step; every outbox payload parsed by `parse_envelope` with key and headers equal to the model's; the migration's rollback and re-apply.

#### Built: SKU batcher and sold-out flag (task 4.3)

`inventory.batcher.ReserveBatcher` (`services/inventory/src/inventory/batcher.py`) turns concurrent reserve requests into `inventory.reserve_batch` calls. Each `inventory-api` process holds one instance on its own `common.db.Database` pool, created in the API lifespan (task 4.4), and several instances on separate pools act like separate replicas.

- **API:** `await batcher.reserve(store_id, product_id, user_id, qty, idempotency_key=None)` returns a `ReserveResult` (`outcome` `GRANTED`, `REPLAY`, `SOLD_OUT` or `LIMIT`, plus `reservation_id`, `qty`, `status`, `expires_at` and the batch's `StockLevels` snapshot; `stock` is `None` when the sold-out flag answered). It raises `SkuNotFound` (404 `NOT_FOUND`), `DatabaseOverloaded` (429 `OVERLOADED`, `Retry-After: 1`) or `DatabaseUnavailable` (503 `DATABASE_UNAVAILABLE`, `Retry-After: 2`), all `ProblemError`s. A `qty` below 1 raises `ValueError` before queueing, so one bad caller cannot fail a whole batch. `ReserveBatcher.from_settings(db, InventorySettings)` reads the configuration; `is_sold_out(...)` exposes the flag (for the Fulfilment_Router), `forget(...)` drops the flag and unknown mark of a SKU (for re-seeds), and `aclose()` refuses new requests and waits for queued ones.
- **Lanes:** one lane per `(store_id, product_id)` with a FIFO queue and one drain task, so at most one database call per SKU is in flight per instance. The first request on an idle SKU starts the drain task at once. Requests arriving while a call runs wait for the next batch, which takes up to `RESERVE_BATCH_MAX_SIZE` (256) queued requests in arrival order. A lane and its task are removed as soon as its queue is empty, so unknown or idle SKUs leave nothing behind.
- **One round trip:** each batch is one `SELECT ... FROM inventory.reserve_batch(...)` on a pooled connection in autocommit, so lock, decision, inserts and commit cost one statement. The arrays carry each request's user, qty, idempotency key (the array is NULL when no request has one), Correlation_ID and `traceparent`, taken from the request context at submission, so every `reservation.created` event carries its own request's ids. Reservation ids are generated in the database (`uuidv7()`).
- **Shared futures:** requests with the same user and `Idempotency-Key` queued in one lane share one entry and its future, so they get the same result and occupy one batch slot. A duplicate that arrives after the first was sent joins the next batch and gets `REPLAY` from the database.
- **Queue budget:** each request's deadline is `QUEUE_BUDGET_MS` (150 ms) after submission. A request still queued at its deadline leaves the queue and gets 429 `OVERLOADED`; a request already sent waits for its result, so a granted reservation is never dropped silently. Shared entries stay queued while any of their callers is waiting. A cancelled caller (client gone) leaves the queue the same way. Pool acquisition has its own `QUEUE_BUDGET_MS` limit in `common.db`, and each call is bounded by `RESERVE_CALL_TIMEOUT_MS` (2,000 ms); a timed-out call answers the whole batch with 503, and any grants it committed expire with their TTL.
- **Sold-out flag:** after a batch that ends with `available = 0` or refused a request for stock, the instance stores `(now + SOLD_OUT_FLAG_TTL_MS, available)` for the SKU. While it is set, requests for more than that `available` get `SOLD_OUT` without I/O, both on arrival and when queued requests are taken for the next batch. With `available = 0` that is every request; after a partial refusal (5 asked, 3 left) smaller requests still go to the database. A batch without a stock refusal and with stock left clears the flag. A stale flag can only cause a brief false 409, never an oversell.
- **Unknown SKUs:** `reserve_batch` returns no rows for an unknown SKU. The instance then remembers the SKU as unknown for `SOLD_OUT_FLAG_TTL_MS` and answers 404 without I/O meanwhile. The cache holds at most 10,000 entries (expired entries are pruned first).
- **Settings:** `inventory.settings.InventorySettings` extends `DatabaseSettings` with `RESERVATION_TTL_S` (120), `RESERVE_BATCH_MAX_SIZE` (256), `SOLD_OUT_FLAG_TTL_MS` (250, 0 disables the flag and the unknown cache) and `RESERVE_CALL_TIMEOUT_MS` (2,000, new in `.env.example`).
- **Verified** with a scratch script against Postgres 18.7 in a testcontainer: 400 concurrent qty-1 requests through three instances on separate pools against stock 100 granted exactly 100 in three database calls (one `version` bump, 100 reservations and 100 outbox rows); the next request was answered from the flag without a call, and one after the TTL went to the database; two requests for an unknown SKU made one call and both got 404; five concurrent requests with one key got one reservation; `LIMIT` and a cross-instance `REPLAY`; a request queued behind a call blocked on the SKU row lock got 429 after about 155 ms while the blocked request was granted after the lock was released; a call past `RESERVE_CALL_TIMEOUT_MS` got 503 and changed no stock; an exhausted pool gave 429; no lanes were left afterwards.

#### Built: `POST /api/cart/reserve` (task 4.4)

`services/inventory/src/inventory/api/reserve.py` serves the reserve endpoint; `inventory/api/runtime.py` holds the process's resources; `inventory/api/main.py` builds the app with `create_app("inventory", routers, lifespan)` (reserve, demo login and, with `EVAL_ENABLED`, the eval router since task 4.5). Importing the module reads no keys and opens no connections, so the image smoke check works without configuration.

- **Lifespan:** reads `InventoryApiSettings` (`InventorySettings` plus `AuthSettings` plus `RESERVE_MAX_QTY`), installs the Access_Token verifier from `SECRETS_DIR/jwks.json`, opens the `Database` pool (application name `inventory-api`, acquire budget `QUEUE_BUDGET_MS`), creates one `ReserveBatcher` and stores all three as `app.state.inventory` (an `InventoryRuntime`, reached by handlers through the `Runtime` dependency). It registers the readiness check `postgres` (`Database.ping`). On shutdown the batcher answers every queued request before the pool closes. If Postgres is unreachable at startup the process exits, and the container restarts.
- **Request:** `Authorization: Bearer <Access_Token>`, body `{store_id, product_id, qty}`, optional `Idempotency-Key`. Unknown body fields (such as the planned `allow_nearest`) are ignored. The token is checked first, so an unauthenticated request gets 401 even with an invalid body.

| Case | Answer |
|---|---|
| Granted, or a replay of the caller's earlier reservation | 201 `{reservation_id, store_id, product_id, qty, expires_at}`; a replay returns the stored reservation (same id, its current `expires_at`) with `Idempotent-Replayed: true` and creates nothing |
| Missing, expired or invalid token, or a `sub` that is not a UUID | 401 `UNAUTHENTICATED` with `WWW-Authenticate` |
| `qty` missing, not a JSON integer, below 1 or above `RESERVE_MAX_QTY` (10); `store_id` or `product_id` missing, empty or longer than 128 characters; `Idempotency-Key` empty, longer than 255 characters or not visible ASCII | 422 `VALIDATION_FAILED` with an `errors` list (`loc` `body.qty` and so on) |
| Same `Idempotency-Key` for the same store and product with a different `qty` | 422 `IDEMPOTENCY_KEY_REUSED` |
| Unknown store or product | 404 `NOT_FOUND` |
| Not enough stock (from the database or the sold-out flag) | 409 `SOLD_OUT` |
| Per-user limit exceeded | 409 `PURCHASE_LIMIT` |
| Queue budget passed (pool or SKU lane) | 429 `OVERLOADED`, `Retry-After: 1` |
| Database connection lost or `reserve_batch` call timed out | 503 `DATABASE_UNAVAILABLE`, `Retry-After: 2`; no reservation is returned |

- **Idempotency scope:** `(user, store_id, product_id, Idempotency-Key)`, the scope of the `reservations_idem` index. The same key for another store or product is a separate request. A refused request (404, 409, 429, 503) stores nothing, so retrying it with the same key is a new attempt. Requests without a key never replay.
- **Numeric ids:** JSON numbers for `store_id` and `product_id` are accepted and converted to strings (`7` → `"7"`); `qty` must be a JSON integer.
- **Not built here:** the Admission_Pass check for Flash_Products (waiting room), rate limits and the in-flight limit, and `allow_nearest` (Fulfilment_Router). Each will sit in front of or around the `batcher.reserve` call.
- **Verified (4.4)** with a scratch script against Postgres 18.7 in a testcontainer, the app in process through httpx `ASGITransport` and keys from `gen_keys.py` in a temp directory: every 401 and 422 case above; 404 for an unknown SKU; a grant writing one reservation, one counter change and one outbox row; a replay with the same key returning the same id and `Idempotent-Replayed` without new rows; 422 `IDEMPOTENCY_KEY_REUSED` for the same key with another qty; a numeric `store_id`; 409 `PURCHASE_LIMIT`; 60 concurrent single-unit requests from different users against 18 units granting exactly 18 and answering 42 with 409 `SOLD_OUT`; after the Postgres container stopped, 503 `DATABASE_UNAVAILABLE` with `Retry-After: 2` and `/readyz` 503.

#### Built: eval hooks and demo login (task 4.5)

`inventory/api/eval_hooks.py` serves `POST /api/eval/setup` and `GET /api/eval/stats`, `inventory/api/demo_login.py` serves `POST /api/auth/demo-login`, `inventory/seed.py` calls the database, and `inventory/identity.py` issues Access_Tokens. The migration `services/inventory/migrations/20261223000200_eval_seed.sql` adds `inventory.seed_sku`, the outbox helper `inventory.write_catalog_event` and a `version` column (default 1) on `stores` and `products`. The lifespan now also loads `identity.pem` (`load_identity_key`) into `InventoryRuntime.identity_key`; the process does not start without it.

- **Mounting:** `inventory.api.main` reads `InventoryRouteSettings` (`EVAL_ENABLED` only) at import and includes the eval router only when the value is exactly `true` (case and surrounding spaces ignored, so `1` or `yes` leave it off, matching the gateway's `{env.EVAL_ENABLED} == "true"` rule). Without the flag, `/api/eval/*` answers 404 from the app itself and is absent from the OpenAPI document. The code default is off; `.env.example` sets `true` for the grader deployment. The demo login router is always mounted.
- **`POST /api/eval/setup`** (no auth): body `{store_id, product_id, stock, users, flash?, per_user_limit?, price?}`. `store_id` and `product_id` follow the reserve rules (1–128 characters, JSON numbers converted to strings). `stock` (0..1,000,000,000) and `users` (0..10,000) are required JSON integers, `flash` a JSON boolean (default `false`), `per_user_limit` an integer from 1 (default none, so no limit), `price` the unit price in paise (0..10^12; default: keep the product's price, 10,000 paise for a new product). Anything else answers 422 `VALIDATION_FAILED` with the `errors` list. Unknown fields are ignored.
  1. One call to `inventory.seed_sku`, a single statement and therefore one transaction. It runs every step below; a lock conflict (SQLSTATE 55P03, or a deadlock 40P01) is retried up to 5 times with 20, 40, 80 and 160 ms pauses, then answers 503 `SEED_BUSY` with `Retry-After: 1`. The call is bounded at 10 s (503 `DATABASE_UNAVAILABLE` after).
  2. `runtime.batcher.forget(store_id, product_id)` drops this process's sold-out flag and unknown-SKU mark. Other replicas keep theirs for at most `SOLD_OUT_FLAG_TTL_MS` (250 ms).
  3. Issues `users` Access_Tokens in a worker thread (`asyncio.to_thread`, about 0.45 s for 10,000), each with a new UUIDv7 `sub`, name `eval-user-<n>` and lifetime `ACCESS_TOKEN_TTL_S` (24 h). No database writes.
  4. Answers 200 `{"users": [{"id", "token"}]}` (exactly that shape, rendered by orjson) and logs `eval.seeded` with the SKU, stock, user count, released count, epoch and version.
- **`inventory.seed_sku(p_store_id, p_product_id, p_stock, p_is_flash, p_per_user_limit, p_price_paise, p_correlation_id, p_traceparent)`**, lock order reservations, then store and product, then SKU:
  1. Locks the SKU's `HELD` and `PENDING_PAYMENT` reservations (`FOR UPDATE`, in id order).
  2. Upserts the store (new: name `Store <id>`, lat and lon 0) and the product (new: name `Product <id>`); existing rows keep their name and location, the product price changes only when `price` is given, and both `version`s are bumped.
  3. Locks the SKU row, or creates it with `total = available = stock` (epoch and version 1). For an existing row it locks, with `NOWAIT`, the active reservations committed after step 1. Such a reservation may be held by a confirm, release or sweep that already waits for the SKU lock, and waiting for it would deadlock; `NOWAIT` makes the call fail with 55P03 instead, and the retry takes that reservation in step 1. It then marks all locked reservations `RELEASED` and resets the row to `total = available = stock`, `held = confirmed = 0`, sets `is_flash`, `per_user_limit` and `unit_price_paise` (the product's price), and bumps `epoch` and `version` once.
  4. Writes, with one correlation id (the request's): `store.upserted` (key `store:<id>`, `aggregate_version` = store `version`) and `product.upserted` (key `product:<id>`) to `inventory.catalog.v1`, one `reservation.released` per released reservation (reason `reseed`, `order_id` and `has_order=1` when it was attached) and finally `stock.adjusted` (reason `seed`, `is_flash`) to `inventory.events.v1`. All inventory events carry the final snapshot and version.
  5. Returns the released count and the snapshot. Invalid arguments raise SQLSTATE `22023`.
- **After a re-seed:** confirmed reservations of earlier epochs stay `CONFIRMED` but no longer count anywhere (counters, per-user limit, stats all use the current `epoch`). No old-epoch reservation is left active, so the sweeper and stale commands cannot touch the new counters: a release finds `RELEASED` and is ignored, a confirm answers `confirm_failed` (`released`), and a late payment's confirm with `allow_rereserve` re-reserves from the new stock.
- **`GET /api/eval/stats?store_id&product_id`** (no auth): 200 `{store_id, product_id, total, available, held, confirmed, oversell_count, active_reservations}` from one query (one snapshot). The four counters come from the SKU row. `oversell_count = max(0, active_qty + confirmed_qty − total)`, where the quantities are summed from the current epoch's reservation rows (`HELD` and `PENDING_PAYMENT`, and `CONFIRMED`), and `active_reservations` counts the active ones. The counters cannot exceed `total` because of the `CHECK` constraints, so the rows are the independent source that can reveal an oversell. Unknown SKU → 404 `NOT_FOUND`; a missing or empty parameter → 422.
- **`POST /api/auth/demo-login`** (no auth): body `{name}`, a display name of 1–64 characters after trimming, without control characters (else 422). It creates a demo user, which is only a new UUIDv7 id (there is no user table), and answers 200 `{user_id, token, expires_at}` with an Access_Token whose `name` is the trimmed name and whose `exp` equals `expires_at`. It logs `auth.demo_login` with the user id. The planned per-IP rate limit (`RATE_LIMIT_LOGIN_IP_*`) arrives with the rate limiter; until then the endpoint is unlimited.
- **Verified** with a scratch script against Postgres 18.7 in a testcontainer, the app in process through httpx `ASGITransport` and keys from `gen_keys.py`: a first seed creating store, product and SKU with three unique users whose tokens verify to their ids, and outbox rows `store.upserted`, `product.upserted`, `stock.adjusted` whose topics, keys, `aggregate_id`s and headers equal what `common.events` derives; reserve with those tokens and stats before and after a confirm; a re-seed with `flash`, `per_user_limit` and `price` releasing the active hold (one `reservation.released`, reason `reseed`, same version as `stock.adjusted`), keeping the confirmed one out of the new epoch, bumping store and product versions and applying the limit in the new epoch; reserve succeeding right after a re-seed that followed a sold-out answer, and after seeding a SKU that had just answered 404; 12 invalid bodies answering 422 problem details; numeric ids and 10,000 users in about 0.45 s; stats 404 and 422; demo login with trimming, `expires_at` equal to `exp`, six invalid names answering 422, and its token reserving; a reservation committed between the seed's two lock steps and held by a transaction waiting for the SKU, making the first attempt fail with `NOWAIT` and the retry release it; `has_order=1` for a released attached reservation; an injected row-level oversell reported as `oversell_count` 2; counters adding up everywhere; the eval routes absent with `EVAL_ENABLED` `false` or `1` (404 from the app); the migration's rollback and re-apply.

#### Built: internal attach (task 4.6)

`inventory/api/attach.py` serves `POST /internal/reservations/{reservation_id}/attach`; `inventory/attach.py` calls `inventory.attach_reservation` (one statement, bounded at 2 s). The gateway never routes `/internal/*`, so only containers on the Docker network reach it. The lifespan now also installs the Service_Token verifier (`load_service_token_verifier(settings, "inventory")`, keys from `SECRETS_DIR/jwks.json`).

- **Request:** `Authorization: Bearer <Service_Token>` with `aud` `inventory` from caller `checkout` (`require_service("checkout")`), path id a UUID, body `{order_id, user_id}` (both UUIDs; the caller passes `order_id = uuid5(ORDER_NAMESPACE, reservation_id)` and the Access_Token `sub`). Unknown body fields are ignored. The token is checked first, so a request without a valid Service_Token gets 401 even with an invalid body.
- **Hold:** an attached reservation expires `PAYMENT_WINDOW_S + RESERVATION_GRACE_S` (600 + 60 s) after the attach, both now part of `InventoryApiSettings` (`attach_hold`).

| Case | Answer |
|---|---|
| `HELD`, owned by `user_id` and unexpired | 200 `{reservation_id, order_id, user_id, store_id, product_id, qty, unit_price_paise, amount_paise, status, expires_at}` with `status` `PENDING_PAYMENT` and the new expiry; `amount_paise = qty × unit_price_paise` (the price captured at reserve time) |
| Repeat for the same `order_id` while `PENDING_PAYMENT` and unexpired, or after `CONFIRMED` | 200 with the same body shape (current `status` and `expires_at`, nothing changed) and `Idempotent-Replayed: true` |
| Unknown reservation, or one owned by another user | 404 `NOT_FOUND` (existence does not leak) |
| Expired (also a lapsed hold not yet swept), released, or attached to another order | 409 `RESERVATION_NOT_ACTIVE` |
| Missing token, an Access_Token, another caller (`kid` not `checkout`), another audience, bad signature or expired | 401 `UNAUTHENTICATED` with `WWW-Authenticate` |
| Path id not a UUID; `order_id` or `user_id` missing or not a UUID | 422 `VALIDATION_FAILED` |
| Queue budget passed | 429 `OVERLOADED`, `Retry-After: 1` |
| Connection lost or the call timed out | 503 `DATABASE_UNAVAILABLE`, `Retry-After: 2` |

- Attach changes no stock counter, takes no SKU lock and writes no event. A replayed reserve request after the attach returns the reservation with its new `expires_at`.
- **Verified** with a scratch script against Postgres 18.7 in a testcontainer, the app in process through httpx `ASGITransport` and keys from `gen_keys.py`: every 401 case above (no token, catalog caller, audience `catalog`, an Access_Token), 422 for a bad body and a non-UUID path, 404 for another user and an unknown id, a first attach (200, `PENDING_PAYMENT`, expiry about 660 s ahead, amount 3 × 4999), a repeat answering the same body with `Idempotent-Replayed`, 409 for another order id and for a lapsed hold, 200 `CONFIRMED` for the same order after a confirm, SKU counters and outbox unchanged by attach, and the route in the OpenAPI document.

### Checkout_Service (`services/checkout`)

- **Responsibility:** orders, `POST /api/checkout`, `POST /api/payments/webhook`, `GET /api/orders/:id`, and orchestration of the checkout saga.
- **Processes:** `checkout-api` ×2, `checkout-worker` ×2 running the outbox relay (leader), saga consumer (on `inventory.events.v1`, pre-filtered to events with `has_order=1`) and saga action runner (`FOR UPDATE SKIP LOCKED` every 200 ms).
- **Owned data:** database `checkout` with `orders` (public `status` plus `payment_status`, `inventory_status`, `pending_action`, `deadline_at`, `refund_requested`), `idempotency_keys`, `outbox`, `inbox`.
- **Produces:** `inventory.commands.v1` (confirm and release commands), `checkout.orders.v1` (`order.created|confirmed|failed|expired|refunded`).
- **Consumes:** `inventory.events.v1` (`reservation.confirmed`, `reservation.confirm_failed`, `reservation.released`, `reservation.expired`), signed webhooks from payment-mock.
- **Key components:**
  - Idempotency store scoped by `(user_id, key)` with a request hash. The same key and body replay the stored response; the same key with a different body returns 422; a request still in progress returns 409 with `Retry-After: 1`.
  - Order identity `order_id = uuid5(ORDER_NAMESPACE, reservation_id)`, so racing checkouts of one reservation converge on one order.
  - Webhook handler: verifies the HMAC over the raw body with `hmac.compare_digest` and a 300 s timestamp window, normalizes several payload shapes, dedupes through the inbox and applies the saga decision in one transaction.
  - Saga core `checkout.saga.decide`: a pure function from order state and event to new state, commands and events. Webhook, consumer and action runner all use it.
  - Synchronous calls: inventory attach (800 ms timeout, circuit breaker) and payment intent creation (300 ms timeout; on failure the action runner retries).
- **Invariants:** at most one intent creation and one refund per order; `CONFIRMED` only after both payment success and inventory confirmation; every status change is an edge of the order status graph.

### Catalog_Service (`services/catalog`)

- **Responsibility:** CQRS read model and `GET /api/stores/:storeId/products`, SSE stock stream `GET /api/stores/{storeId}/stream`, replay command.
- **Processes:** `catalog-api` ×2, `catalog-projector` ×1 (`catalog.projector.main:run`, group `catalog-projector`). Replay runs as `python -m catalog.replay`.
- **Owned data:** database `catalog` with `stores` (including `listing_version`), `products`, `store_products`. Redis `catalog:listing:{store}` (L2) and pub/sub channel `catalog:events:{store}`.
- **Consumes:** `inventory.events.v1`, `inventory.catalog.v1`. Produces no Kafka events.
- **Key components:**
  - Listing path: L1 in-process cache (`L1_TTL_MS`) → L2 Redis → database with single-flight per store. Pre-encoded JSON bytes, weak ETag and 304 on `If-None-Match`.
  - Projector: collapses snapshots per SKU to the highest version, upserts with a version guard, bumps `listing_version`, writes L2 with a compare-and-set script and publishes invalidations.
  - Degradation: if Redis and the database both fail, serve the last L1 entry with `Warning: 110` and `"stale": true`; 503 only with no cached copy.
  - Replay: rebuilds shadow tables from the earliest offsets and swaps them in one transaction while the live projector keeps running.
- **Invariants:** the read model never goes backwards per SKU; duplicates and replays are harmless (version guard instead of an inbox).

### Payment_Mock (`services/payment_mock`, package `payment-mock`)

- **Responsibility:** mock payment provider: intents, cancel, refunds and delayed signed webhooks with fault injection.
- **Processes:** `payment-mock` ×1 (API plus webhook delivery worker).
- **Owned data:** database `payments` with `intents`, `refunds`, `webhook_deliveries`.
- **Internal API (Service_Token, caller `checkout`):** `POST /v1/payment_intents`, `GET /v1/payment_intents/{id}`, `POST /v1/payment_intents/{id}/cancel`, `POST /v1/refunds`, `PUT /internal/admin/faults` (operator key).
- **Behaviour:** the outcome is decided at intent creation (forced by `X-Mock-Payment-Outcome`, else `DECLINE_RATE`; `timeout` means no webhook). Webhooks are delivered after `WEBHOOK_MIN_DELAY_S`..`WEBHOOK_MAX_DELAY_S` and retried with backoff up to `WEBHOOK_MAX_ATTEMPTS`. `DROP_RATE`, `DUPLICATE_RATE` and `ERROR_RATE` inject faults.
- **Invariants:** one intent per idempotency key; at most one refund per intent.

### Notification_Worker and Restock_Advisor (`services/notifier`)

- **Responsibility:** customer notifications from order and expiry events, `GET /api/notifications`, restock suggestions at `GET /api/stores/{storeId}/restock-suggestions`.
- **Processes:** `notifier` ×1 (API and both consumers).
- **Owned data:** database `notifier` with `notifications` (unique per `(user_id, source_event_id)`), `sku_velocity`, `inbox`.
- **Consumes:** group `notifier` on `checkout.orders.v1` and `inventory.events.v1` (`reservation.expired`); group `restock` on `inventory.events.v1`.
- **Behaviour:** notifications are recorded and delivery is logged (`notification.sent`) as a stand-in for SMS and push. The Restock_Advisor keeps an EWMA sales velocity per SKU (`VELOCITY_TAU_S`) and suggests `max(0, ceil(v·(LEAD_TIME_S + COVER_S) + SAFETY_STOCK − available))` for products projected to sell out within `LEAD_TIME_S`.

### Ops_Copilot (`services/ops_copilot`, package `ops-copilot`)

- **Responsibility:** `POST /api/ops/ask`, DLQ admin API (`GET /api/ops/dlq`, `POST /api/ops/dlq/replay`), MCP server at `/mcp`. All require the operator bearer `OPS_API_KEY`.
- **Processes:** `ops-copilot` ×1.
- **Owned data:** none. It reads Prometheus, Loki and the DLQ topics.
- **Behaviour:** resolves clock times in `COPILOT_TZ`, runs a deterministic analyzer over the incident window (±5 min against a 30 min baseline) that ranks candidate causes with metric and log evidence, then asks an OpenAI-compatible LLM (`LLM_BASE_URL`, `LLM_MODEL`, default Gemini `gemini-flash-latest`) to write a cited answer. If the LLM fails, it returns the analyzer's findings with `llm_used=false`. The MCP server (official `mcp` SDK, streamable HTTP) exposes the same tools.

## Cross-cutting concerns

### Authentication and keys

`scripts/gen_keys.py` (built) writes these files to `secrets/` (gitignored). Existing keys are kept on re-run; `--rotate` replaces them; `jwks.json` is always rebuilt from the private keys.

| File | Content | Used by |
|---|---|---|
| `identity.pem` | Ed25519 private key, `kid` `blinkut-identity` | `inventory-api` only (dev issuer: eval setup and demo login) |
| `service-<name>.pem` | One Ed25519 private key per service, `kid` = uv package name (`inventory`, `checkout`, `catalog`, `payment-mock`, `notifier`, `ops-copilot`) | the service itself, to sign Service_Tokens |
| `jwks.json` | Public keys as OKP/Ed25519 JWKs with `kid`, `alg` `EdDSA`, `use` `sig` | every verifier |
| `admission-pass.key` | Random HMAC secret (32 bytes, URL-safe base64) | inventory (Admission_Pass signing and verification) |

Services read them from `SECRETS_DIR` (`/run/secrets` in containers). `docker-compose.yml` (task 3.1) declares every file as a top-level Compose secret named after the file (`jwks.json`, `identity.pem`, `admission-pass.key`, `service-<name>.pem`), so a container that lists a secret sees it at `/run/secrets/<file>`. No container mounts one yet; each application container will list only the files it needs when its task wires it in. Compose mounts file secrets as read-only bind mounts with the host file's permissions, so the files must be readable by the image user (UID 10001).

Tokens (built in `common.auth`, task 2.3). `inventory-api` verifies Access_Tokens on `POST /api/cart/reserve` (task 4.4), issues them from eval setup and demo login (task 4.5, `inventory.identity`, with `sub` = a new UUIDv7), and verifies Service_Tokens (audience `inventory`, caller `checkout`) on the internal attach endpoint (task 4.6). No service signs Service_Tokens yet; checkout will when its attach client lands:

- **Access_Token:** EdDSA JWT (header `kid` `blinkut-identity`) with `iss` `blinkut-identity`, `aud` `blinkut-api`, `sub`, `name`, `iat`, `exp` (`ACCESS_TOKEN_TTL_S`, default 24 h). `issue_access_token(identity_key, sub, name, ttl_s)` signs one (about 40 µs); only `inventory-api` loads `identity.pem` (in its lifespan, since task 4.5). In production an identity provider would hold this role.
  - `verify_access_token(token, public_key)` checks the signature (algorithm pinned to `EdDSA`), `iss`, `aud`, the required claims and the lifetime with `JWT_LEEWAY_S` (30 s): a token is expired once `now >= exp + leeway` and rejected if `iat > now + leeway`. Tokens longer than 4,096 characters are rejected before parsing.
  - `AccessTokenVerifier` wraps it with a bounded LRU (default 50,000 entries) of verified claims keyed by the token string. A hit skips Ed25519 verification (about 120 µs) and is served until `exp + leeway`, then evicted. Failed verifications are not cached.
- **Service_Token:** EdDSA JWT with header `kid` and `iss` = calling service, `aud` = target service, `iat`, `exp` = `iat` + `SERVICE_TOKEN_TTL_S` (300 s). `ServiceTokenSigner(service, private_key)` caches one token per audience and reuses it for `SERVICE_TOKEN_REUSE_S` (240 s), so a reused token always has at least 59 s left. `authorization_header(audience)` returns the `Authorization` header for httpx calls.
  - `ServiceTokenVerifier(service, jwks_keys)` reads the unverified `kid`, rejects callers outside the route's allowed list before any cryptography, verifies the signature with that caller's key from `jwks.json`, and requires `iss == kid` and `aud` = this service. The identity key is never accepted for Service_Tokens. Asymmetric keys mean verifiers cannot mint tokens.
- **FastAPI wiring:** `install_auth(app, access_verifier=..., service_verifier=...)` stores the verifiers on `app.state`. `require_user` (or the `CurrentUser` annotated type) and `require_service("checkout", ...)` read the `Authorization: Bearer` header. Missing tokens answer 401 `UNAUTHENTICATED` with `WWW-Authenticate: Bearer`; invalid, expired, wrong-audience or disallowed-caller tokens answer 401 with `WWW-Authenticate: Bearer error="invalid_token"`, both as problem details.
- **Settings and keys:** `AuthSettings` (extends `ServiceSettings`) adds `SECRETS_DIR`, `ACCESS_TOKEN_TTL_S`, `JWT_LEEWAY_S`, `SERVICE_TOKEN_TTL_S` and `SERVICE_TOKEN_REUSE_S` (reuse must be shorter than the TTL). `load_jwks`, `load_identity_key`, `load_access_token_verifier`, `load_service_token_verifier` and `load_service_token_signer` build everything from the files in `SECRETS_DIR`; JWKS entries other than OKP/Ed25519 with `alg` `EdDSA` are skipped.
- **Property test (Property 11, task 2.4):** `libs/common/tests/test_auth_properties.py` checks with Hypothesis, using keys generated in the test, that issued Access_Tokens verify to the same `sub`, `name`, `iat` and `exp` anywhere inside `[iat - leeway, exp + leeway)` (directly and through the LRU), that any changed character that alters the signing input or signature is rejected, that tokens past `exp + leeway` are rejected and evicted from the LRU, that other audiences and foreign keys are rejected, and that Service_Tokens verify only at their audience, for allowed callers, within their lifetime. The eval-setup part of Property 11 (`users` 0..10,000 unique ids) is not covered by a test yet; the endpoint exists since task 4.5.
- **Admission_Pass:** `base64url(user|sku|exp).hmac_sha256`, valid for `ADMISSION_PASS_TTL_S` (120 s), verified without I/O.
- **Webhook signature:** `X-Signature: t=<unix>,v1=<hex>` with HMAC-SHA256 over `"<t>.<raw body>"` using `WEBHOOK_SECRET`, tolerance `WEBHOOK_TOLERANCE_S` (300 s).
- **Operator key:** bearer `OPS_API_KEY` for `/api/ops/*`, `/mcp` and admin endpoints.
- Wrong owner on a resource returns 404, so existence does not leak.

### Idempotency

- Reserve: optional `Idempotency-Key`, deduplicated inside `reserve_batch` after the SKU lock (unique index on `(user_id, store_id, product_id, idempotency_key)`), and within one batch by sharing a future. Both sides are built: in the database (task 4.1) matching reservations come back as `REPLAY`, including duplicates inside one batch; in the SKU batcher (task 4.3) duplicates queued together share one entry and future. The reserve endpoint (task 4.4) reads the header: a replay answers 201 with the stored reservation and `Idempotent-Replayed: true`, and the same key with a different `qty` for the same store and product answers 422 `IDEMPOTENCY_KEY_REUSED`.
- Checkout: mandatory `Idempotency-Key`, stored in `idempotency_keys` with the final response in the same transaction as the order insert. Order ids derive from reservation ids.
- Payment_Mock: every intent, cancel and refund call carries an idempotency key (`order_id`, `intent:{order}`, `cancel:{order}`, `refund:{order}`).
- Webhooks and consumers: dedupe through the `inbox` table (`(consumer, event_id)` primary key) inside the side-effect transaction. The catalog projector uses version guards instead.

### Event delivery (outbox, relay, consumers)

- Request handlers never publish to Kafka. They insert into the service's `outbox` table on the same connection and transaction as the state change. A ruff rule (TID251) bans importing `common.kafka.producer` and `confluent_kafka` in `api` packages.
- The outbox relay holds a Postgres advisory lock (one leader per service), reads unpublished rows by id in batches of 1,000, publishes with an idempotent producer (`acks=all`, `linger.ms=2`, lz4), waits for every delivery report and only then deletes the rows. It polls every 20 ms when idle and loops at once when a batch was full. A crash republishes, and consumers dedupe.
- The consumer runner stores offsets only after a handler's transaction commits, processes partitions concurrently and messages within a partition in order, and skips unwanted event types by header without parsing JSON. Infrastructure errors pause the partition and retry; handler errors retry 5 times, then the message goes to `<topic>.dlq` with `x-error`, `x-consumer`, `x-attempts` and `x-original-*` headers. Validation errors go to the DLQ at once.
- Envelope: `id` (UUIDv7), `type`, `source`, `time`, `correlation_id`, `causation_id`, `aggregate_id`, `aggregate_version`, `schema_version`, `data`. Kafka headers: `event_type`, `event_id`, `correlation_id`, `traceparent`, `schema_version`, `has_order` (inventory events only). Every inventory event carries `stock: {total, available, held, confirmed, version, epoch}`.

| Topic | Partitions | Key | Retention | Producer |
|---|---|---|---|---|
| `inventory.events.v1` | 24 | `store_id:product_id` | 30 days | inventory |
| `inventory.catalog.v1` | 6 | `store:<id>` or `product:<id>` | compact + 30 days | inventory |
| `inventory.commands.v1` | 24 | `store_id:product_id` | 7 days | checkout |
| `checkout.orders.v1` | 12 | `order_id` | 30 days | checkout |
| `<topic>.dlq` | 3 | original key | 30 days | consumers |

The one-shot `topics-init` container (task 3.1, `deploy/redpanda/topics-init.sh`) creates these eight topics in the local stack with replication factor 1: `cleanup.policy=delete` and `retention.ms` of 30 or 7 days, and `compact,delete` for `inventory.catalog.v1`. It also turns off `auto_create_topics_enabled`, so a producer that names an unknown topic fails instead of creating one with default settings. Re-runs re-apply retention and cleanup policy to existing topics. They never change a partition count, because that would remap keys to partitions and break per-key order; a mismatch is only logged as a warning. The script's list must match `common.events.TOPICS`.

Built in `common.events` (task 2.5). The inventory database writes outbox rows for `reservation.created` (reserve), the transition events (task 4.2 functions) and, since task 4.5, `store.upserted`, `product.upserted`, `reservation.released` and `stock.adjusted` from eval setup. Nothing publishes or consumes them yet: the outbox writer, relay and consumer runner are built (tasks 2.7, 2.8, 2.9) but no worker runs them.

- `Envelope[T]` is a frozen Pydantic generic model with the fields above. `id` is a UUIDv7 (`new_event_id()`), `time` must be timezone-aware, and a validator rejects an envelope whose `type` differs from its payload model's event type. `to_bytes()` serializes with orjson; `decode_envelope(raw)` and `parse_envelope(dict)` look up `type` in the registry and validate against that model, raising `UnknownEventTypeError` (a `ValueError`) for unregistered types.
- `make_envelope(data, source=..., ...)` takes the correlation id from the request context (or creates one), sets `aggregate_id` to the event's partition key unless given, and for inventory events defaults `aggregate_version` to the snapshot `version`. Other events must pass `aggregate_version`.
- `envelope.topic`, `envelope.partition_key` and `envelope.kafka_headers()` come from the registry. The headers carry `event_type`, `event_id`, `correlation_id`, `schema_version`, `traceparent` (from the current trace context when bound) and, for inventory events only, `has_order` (`"1"` when the payload has an `order_id`).
- Property test 15 (`libs/common/tests/test_events_property.py`, task 2.6) generates every registered payload type and checks that `decode_envelope(envelope.to_bytes())` returns an equal envelope with the same payload class and identical bytes on re-encode, and that topic, partition key and default `aggregate_id` are `store_id:product_id` for inventory events and commands, `store:<id>` / `product:<id>` for catalog events and the order id for order events. A unit test fails if a registered type has no strategy. Generated integers stay within Postgres `bigint`, the range the services store.
- `EVENT_REGISTRY` maps each of the 15 event types to an `EventSpec` (payload model, topic, `partition_key(data)`, `schema_version`, parametrized envelope model). `TOPICS` lists the four topics with partitions, retention and compaction; `dlq_topic(name)` gives `<name>.dlq`.
- Payload models (frozen, money in integer paise, ids as UUIDs, store and product ids non-empty strings):

| Event | Payload model | Fields besides `store_id`, `product_id` |
|---|---|---|
| `reservation.created` | `ReservationCreated` | `reservation_id`, `user_id`, `qty`, `expires_at`, `stock` |
| `reservation.confirmed` | `ReservationConfirmed` | `reservation_id`, `order_id`, `user_id`, `qty`, `rereserved`, `stock` |
| `reservation.released` | `ReservationReleased` | `reservation_id`, `order_id?`, `user_id`, `qty`, `reason`, `stock` |
| `reservation.expired` | `ReservationExpired` | `reservation_id`, `order_id?`, `user_id`, `qty`, `stock` |
| `reservation.confirm_failed` | `ReservationConfirmFailed` | `reservation_id`, `order_id`, `user_id`, `reason`, `stock` |
| `stock.adjusted` | `StockAdjusted` | `reason` (`seed` or `restock`), `is_flash`, `stock` |
| `store.upserted` | `StoreUpserted` | `name`, `lat`, `lon` (no `product_id`) |
| `product.upserted` | `ProductUpserted` | `name`, `price_paise` (no `store_id`) |
| `inventory.confirm_reservation` | `ConfirmReservation` | `reservation_id`, `order_id`, `allow_rereserve` |
| `inventory.release_reservation` | `ReleaseReservation` | `reservation_id`, `order_id`, `reason` |
| `order.created`, `.confirmed`, `.failed`, `.expired`, `.refunded` | `OrderCreated` … `OrderRefunded` | `order_id`, `user_id`, `reservation_id`, `qty`, `amount_paise`, `status`, `reason?` |

`stock` is a `StockSnapshot` whose validator requires `available + held + confirmed = total`. `ORDER_NAMESPACE` and `order_id_for(reservation_id)` implement `order_id = uuid5(ORDER_NAMESPACE, reservation_id)`.

Built in `common.outbox` and `common.inbox` (task 2.7). The inventory migration (task 4.1) creates both tables; every other service migration must create them with exactly this shape (the same DDL is in `common.outbox.OUTBOX_DDL` and `common.inbox.INBOX_DDL`):

```sql
CREATE TABLE outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic text NOT NULL,
  key text NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  headers jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now())
WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);

CREATE TABLE inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id));
```

- `OutboxWriter.add(conn, event, headers=None)` inserts one row on the caller's connection, so it commits or rolls back with the caller's transaction. It stores the registry's `topic`, the partition key as `key`, `event_type`, the envelope's JSON (`to_bytes()`) as `payload`, and `headers` = `kafka_headers()` (`event_type`, `event_id`, `correlation_id`, `schema_version`, `traceparent` from the current trace context, `has_order` for inventory events) with any extra `headers` merged over them. It takes any object with `type`, `topic`, `partition_key`, `to_bytes()` and `kafka_headers()` (the `OutboxEvent` protocol), which `Envelope` satisfies.
- `Inbox.claim(conn, consumer, event_id)` runs `INSERT INTO inbox (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING` and returns `False` when that consumer already processed the event. Called inside the side-effect transaction, the claim commits or rolls back with the effect.
- Property test (Property 12, task 2.11): `libs/common/tests/test_inbox_property.py` runs against a real Postgres 18.7 started by testcontainers (one container per test module, `fsync` off, tables truncated per example). A handler with a non-idempotent side effect (an event row plus an additive per-account balance) is guarded only by `Inbox.claim` inside `Database.transaction()`. Hypothesis generates rounds of deliveries for two consumers, with duplicates, deliveries that raise after the side effect (rollback), and up to four concurrent deliveries per round. The test checks that each `(consumer, event)` pair with at least one successful delivery is applied exactly once, that rolled-back attempts leave no claim so a later redelivery is processed, that a duplicate of a committed event is skipped, that the `inbox` rows equal the applied pairs, and that the balances equal processing each distinct event once.

Built in `common.kafka.producer` and `common.relay` (task 2.8). No worker runs the relay yet.

- `AIOProducer(bootstrap_servers, client_id=...)` wraps the librdkafka `Producer` with `PRODUCER_CONFIG` (`enable.idempotence=true`, `acks=all`, `linger.ms=2`, `compression.type=lz4`, `max.in.flight=5`). `await produce(topic, value, key=..., headers=...)` enqueues one message (waiting while the local queue is full) and returns an asyncio future that resolves to the ack time or fails with `KafkaException`. A daemon thread polls delivery reports and settles the futures on the event loop. `close()` flushes for up to 5 s. `is_fatal(exc)` flags errors after which the producer must be recreated.
- `KafkaSettings` (`common.kafka.settings`) adds `KAFKA_BOOTSTRAP_SERVERS` to `ServiceSettings`.
- `OutboxRelay(service, database_url=..., bootstrap_servers=...)`, `await relay.run()` until cancelled:
  - Opens a dedicated asyncpg connection (application name `<service>-outbox-relay`) and calls `pg_try_advisory_lock(key)`, where `key` is a signed 64-bit xxh64 of `outbox-relay:<service>`. Non-leaders retry every 2 s. The leader reads and deletes on that same connection, so a lost connection ends both the lock and publishing; the relay then reconnects and re-elects after 2 s.
  - Loop: `SELECT id, topic, key, payload, headers, created_at FROM outbox ORDER BY id LIMIT 1000`, produce every row with its stored key and headers, await every delivery report, then `DELETE FROM outbox WHERE id = ANY($1)`. It sleeps 20 ms after an empty batch and loops at once otherwise.
  - On a failed delivery it deletes only the acknowledged prefix (rows before the first failure, in id order), logs `outbox.publish_failed` and retries the rest with backoff from 100 ms doubling to 2 s, until Kafka acknowledges. A fatal producer error recreates the producer.
  - Metrics, labelled `service`: `outbox_backlog` (rows in the batch when it was not full; `count(*)` at most once a second while batches are full; 0 when empty) and `outbox_publish_latency_seconds` (row `created_at`, the inserting transaction's start time, to the ack).

Built in `common.kafka.consumer` (task 2.9). No worker runs a consumer yet.

- `create_consumer(bootstrap_servers, group_id=..., client_id=...)` returns a `confluent_kafka.aio.AIOConsumer` with `CONSUMER_CONFIG` (`enable.auto.commit=true`, `enable.auto.offset.store=false`, `auto.offset.reset=earliest`) and an error callback that logs `kafka.consumer_error`. librdkafka commits stored offsets every 5 s, on rebalance and on close.
- `Subscription(event_types, handler, required_headers={})` declares the `event_type` header values a handler wants, optionally narrowed by other headers (the saga consumer will use `{"has_order": "1"}`). Event types must be registered; their topics come from `EVENT_REGISTRY`, and each type may belong to only one subscription per runner. The handler receives a `ConsumedEvent` (decoded `envelope`, `topic`, `partition`, `offset`, `key`, `headers`).
- `ConsumerRunner(consumer, name=..., subscriptions=..., dead_letters=...)`, `await runner.run()` until `runner.stop()`; the caller closes the consumer afterwards. `name` is the consumer group label in metrics and the `x-consumer` header.
  - The poll loop is the only code that calls the consumer: `consume(500, 0.2 s)`, then it hands each partition's messages to that partition's worker task, stores completed offsets with `store_offsets`, pauses or resumes partitions, and every 5 s reports lag. Worker tasks run partitions concurrently and process each partition's messages one at a time in offset order. A message's offset (`offset + 1`) is recorded only after its handler returned, it was skipped, or it reached the DLQ, so stored offsets never pass unprocessed work.
  - Pre-filter: a message whose `event_type` header (or required headers) matches no subscription is skipped and its offset stored without JSON parsing. Matching messages are decoded with `decode_envelope`; a decode failure, or an envelope type that disagrees with the header, goes to the DLQ at once.
  - Errors, classified by `classify_error`:
    - Transient: `TransientError`, `common.db` connection errors (`is_connection_error`), `DatabaseOverloaded`, `TimeoutError`, `httpx.TransportError`, Postgres serialization failures and deadlocks. Retried forever with jittered backoff from 100 ms doubling to 5 s; the partition is paused meanwhile, and other partitions continue.
    - Invalid: `InvalidEventError` and Pydantic `ValidationError`. Sent to the DLQ at once.
    - Any other handler error: retried 5 times with backoff from 50 ms doubling (cap 1.6 s), so 6 attempts in total, then sent to the DLQ.
  - DLQ: the original key and value go to `<topic>.dlq` with the original headers (earlier `x-*` DLQ and replay markers removed) plus `x-error` (`<ExceptionType>: <message>`, at most 1,000 characters), `x-consumer`, `x-attempts`, `x-original-topic`, `x-original-partition` and `x-original-offset`. The runner waits for the delivery report; if publishing fails it pauses the partition and retries with the transient backoff. Then it continues with the next message. `dead_letters` is any object with `common.kafka.producer.AIOProducer`'s `produce(topic, value, key=, headers=)` signature (`DeadLetterProducer` protocol).
  - Backpressure: a partition is paused when its worker holds 500 unprocessed messages and resumed below 250, so the runner pulls no faster than it processes. librdkafka resumes fetching after the last message it handed out.
  - Rebalance: on revoke, the revoked partitions' workers finish their current message (up to 10 s, then cancelled) and their offsets are stored before the partitions are handed over. On a lost assignment, workers are cancelled and nothing is stored. Shutdown works like revoke for all partitions; queued messages are left uncommitted for redelivery.
  - Context: each message is processed inside `bound_request_context` with the `correlation_id` header (or a new id when missing or invalid) and a child span of the `traceparent` header (or a new trace), so handler logs and outbox rows written by the handler carry the event's Correlation_ID and trace.
  - Metrics: `consumer_events_total{group,topic,outcome}` with outcomes `processed`, `skipped`, `dead_lettered` and `retried` (one per failed attempt); `consumer_handle_seconds{group,topic}` per handler call; `consumer_lag{group,topic}`, the sum over this process's partitions of the cached high watermark minus the next unprocessed offset.
  - A worker task that crashes stops the runner, and `run()` re-raises the error so the process restarts. A fatal consumer error does the same.
- Property test (Property 13, task 2.10): `libs/common/tests/test_consumer_ordering_property.py` drives `ConsumerRunner` without a broker. A fake `KafkaConsumer` hands out real `confluent_kafka.Message` objects carrying real envelopes and headers, in an interleaved arrival order over up to four partitions of two topics, with offset gaps, small batch sizes and backlog limits that trigger pause and resume. A paused partition's undelivered messages are held back until resume, as librdkafka does. Each message is processed, skipped by the pre-filter, or dead-lettered after handler retries or as invalid. Processed messages may first fail with transient or handler errors. A fake `DeadLetterProducer` records DLQ deliveries. The test checks that handler calls per partition, retries included, follow offset order exactly with no overlapping calls; that every `store_offsets` call is strictly increasing, follows a consumed message, and comes only after all earlier non-skipped messages of that partition finished; and that the final stored offset is the last offset + 1. Retry backoffs are shortened to milliseconds, so 100 examples take about 10 s.

### Spike protection and rate limits

- GCRA rate limits in Redis (one Lua call) per user and per IP: `RATE_LIMIT_USER_*` 20/40, `RATE_LIMIT_IP_*` 5000/10000, `RATE_LIMIT_LOGIN_IP_*` 2/20 (rps/burst). If Redis fails, an in-process limiter takes over for 5 s.
- Concurrency limit per replica on mutating routes (`MAX_IN_FLIGHT`, 512) → 429 `Retry-After: 1`.
- Queue budget (`QUEUE_BUDGET_MS`, 150) for a database connection or batch slot → 429 on timeout, 503 on connection errors.
  - Built for database connections (task 2.7, `common.db`): `Database.acquire()` and `Database.transaction()` wait at most `QUEUE_BUDGET_MS` for a pool connection and raise `DatabaseOverloaded` (429 `OVERLOADED`, `Retry-After: 1`) on timeout. A failed connect or a connection lost while acquiring or inside the block raises `DatabaseUnavailable` (503 `DATABASE_UNAVAILABLE`, `Retry-After: 2`); the original error is chained as the cause. Both subclass `ProblemError`, so handlers return them as problem details without extra code. Workers open their pool with a longer `acquire_timeout_s`.
  - Built for batch slots (task 4.3, `inventory.batcher`): a reserve request still queued in its SKU lane after `QUEUE_BUDGET_MS` raises the same `DatabaseOverloaded`. `POST /api/cart/reserve` (task 4.4) passes both straight to the client.
- Circuit breaker on checkout → inventory (`BREAKER_*`) → 503 `DEPENDENCY_UNAVAILABLE`.
- Waiting room for Flash_Products (`ADMISSION_RATE`, 50 per second).
- All 429 responses carry `Retry-After`; rate-limit responses also carry `RateLimit-Policy` and `RateLimit`.

### Errors

Every error is an RFC 9457 problem details body `{type, title, status, detail, code, correlation_id}` with media type `application/problem+json`. Middleware is pure ASGI, never `BaseHTTPMiddleware`.

Built in `common.problems` and `common.correlation` (task 2.1):

- `type` is `urn:blinkut:problem:<code in kebab case>` (for example `urn:blinkut:problem:sold-out`); `title` defaults to the HTTP status phrase; `correlation_id` is the request's Correlation_ID.
- Application code raises `ProblemError(status, code, detail, headers=...)`. HTTP errors from routing and `HTTPException` keep their status and headers (for example `Allow` on 405) and get a code from the status: `UNAUTHENTICATED` for 401, `VALIDATION_FAILED` for 422, `INTERNAL` for 500, otherwise the status name (`NOT_FOUND`, `METHOD_NOT_ALLOWED`).
- Request validation errors return 422 `VALIDATION_FAILED` with an `errors` extension member listing `{loc, msg, type}` per field. Input values are never echoed back.
- Unhandled exceptions are caught by `CorrelationMiddleware`, logged with the stack trace as `request.unhandled_exception`, and answered with 500 `INTERNAL`. The middleware still has the request context at that point, so the body and the `X-Correlation-ID` header carry the right id.

### Observability

- **Logs:** structlog JSON lines (via orjson) to stdout with `timestamp`, `level`, `service`, `event`, `correlation_id`, `trace_id`, `span_id`. Middleware reads or creates `X-Correlation-ID` and `traceparent`; internal HTTP calls and outbox headers carry both. 2xx, 409 and 429 access logs are sampled at `ACCESS_LOG_SAMPLE` (0.05). Alloy ships logs to Loki with labels `service` and `level` only.
  - Built (task 2.1): `common.logging.configure_logging(service, level)` renders structlog and stdlib records through the same processors, so every line is one JSON object; the three correlation fields are always present (`null` outside a request). It also redirects Granian's `_granian` and `granian.access` loggers to this handler in the process that calls it. Named loggers add `logger_name`. Unhandled exceptions add an `exception` field with the formatted traceback. Every API calls it through the app factory (task 2.2).
  - Built (task 2.1): `CorrelationMiddleware` accepts an inbound `X-Correlation-ID` only if it matches `[A-Za-z0-9._:-]{1,128}` (otherwise it generates a UUIDv7), parses a W3C `traceparent` (keeping trace id and flags, with a new span id for this hop) or creates a new trace with flags `00`, binds the ids to contextvars (`common.context`) and structlog, and returns `X-Correlation-ID` on every response. Each request writes one `http.request` access log with `method`, `path`, route template `route`, `status` and `duration_ms`: 5xx at `error`, other 4xx (except 409 and 429) at `warning`, all of them unsampled.
  - Built (task 2.9): the consumer runner binds each event's `correlation_id` and `traceparent` headers to the context while its handler runs (see [Event delivery](#event-delivery-outbox-relay-consumers)).
  - Planned: httpx hooks (they read `common.context`) and the Alloy and Loki pipeline.
- **Metrics:** prometheus-client on port 9000 per process, labeled with route templates, never raw paths. Business metrics include `reservations_total`, `reserve_batch_size`, `orders_total`, `oversell_count`, `outbox_backlog`, `consumer_lag`, `read_model_lag_seconds`, `dlq_depth`, `circuit_breaker_state` and `ratelimit_rejections_total`.
  - Built (task 2.2): `MetricsMiddleware` (pure ASGI) records `http_requests_total` and `http_request_duration_seconds` with labels `service`, `route`, `method`, `status`. `route` is the matched route template including any mount prefix (`/api/stores/{store_id}/products`); unmatched requests are labeled `<unmatched>`, and methods outside the standard seven become `OTHER`, so no label carries client input. Duration buckets run from 1 ms to 10 s. `start_metrics_server(port)` serves the process's default registry (including process and GC collectors) at `:METRICS_PORT/metrics` (default 9000) once per process; port 0 disables it. The app factory starts it in the lifespan, so under Granian it runs in the worker process that serves requests.
  - Built: `outbox_backlog` and `outbox_publish_latency_seconds` (task 2.8); `consumer_events_total`, `consumer_handle_seconds` and `consumer_lag` (task 2.9).
  - Planned: the other business metrics (they are added by the tasks that own them).
- **Traces:** OpenTelemetry SDK with parent-based 10% sampling, exported over OTLP/HTTP to Alloy (port 4318), stored in Tempo and linked to logs by `trace_id`.
- **Dashboards:** Grafana provisioned from `deploy/grafana/`, reachable at `/grafana/*`.
- **Health:** `/healthz` checks only the event loop; `/readyz` checks the service's database and, for write paths, Redis.
  - Built (task 2.2, `common.health`): every API serves `GET /healthz` → 200 `{"status": "ok"}` (answering at all proves the event loop runs) and `GET /readyz`. `/readyz` runs the app's named `Readiness` checks concurrently, each with a 1 s timeout; a check fails if it raises, times out or returns `False`. All passing → 200 `{"status": "ready", "checks": {name: "ok"}}`; otherwise 503 problem details with code `NOT_READY`, `Retry-After: 2` and a `checks` member (`ok`, `failed` or `timeout` per check). Each failure is logged as `readiness.check_failed` with the exception type only. `inventory-api` registers the check `postgres` (`Database.ping`, task 4.4); the other APIs register none yet, and the Redis and broker checks arrive with those clients.

### Configuration

All configuration comes from environment variables read by pydantic-settings. Every service's settings class extends `common.settings.ServiceSettings` (built, task 2.1), which reads the environment and an optional `.env` in the working directory, ignores keys it does not declare (all services share one `.env`), is immutable, and defines the shared `LOG_LEVEL`, `ACCESS_LOG_SAMPLE` and `METRICS_PORT` (task 2.2). `.env.example` (built) lists every key with safe defaults, grouped by section: gateway, eval, auth and secrets, webhooks, Postgres, Redis and Redpanda, internal URLs, spike protection, inventory, checkout, Payment_Mock, catalog, notifier, Ops_Copilot, observability, Web_UI. `.env` and `secrets/` are gitignored. Key flags:

| Key | Default | Effect |
|---|---|---|
| `EVAL_ENABLED` | `true` in `.env.example` (off when unset) | Exactly `true` mounts `/api/eval/*` in `inventory-api` (built, task 4.5); the gateway returns 404 otherwise |
| `WEBHOOK_SECRET`, `WEBHOOK_TOLERANCE_S` | `whsec_aiopen_r2_test`, 300 | Webhook HMAC secret and timestamp window |
| `RESERVATION_TTL_S` | 120 | Lifetime of a `HELD` reservation |
| `PAYMENT_WINDOW_S`, `RESERVATION_GRACE_S` | 600, 60 | Pending-payment lock and inventory safety margin |
| `RESERVE_MAX_QTY` | 10 | Max `qty` per reserve request |
| `RESERVE_BATCH_MAX_SIZE`, `SOLD_OUT_FLAG_TTL_MS`, `RESERVE_CALL_TIMEOUT_MS` | 256, 250, 2000 | SKU batcher: requests per batch, sold-out flag and unknown-SKU cache lifetime, bound on one `reserve_batch` call |
| `QUEUE_BUDGET_MS`, `MAX_IN_FLIGHT` | 150, 512 | Load shedding |
| `L1_TTL_MS` | 1000 | Catalog in-process cache freshness |
| `DECLINE_RATE` | 0.0 (0.1 in our load and chaos runs) | Payment_Mock decline fraction |
| `WEBHOOK_MIN_DELAY_S`, `WEBHOOK_MAX_DELAY_S`, `WEBHOOK_MAX_ATTEMPTS` | 0.5, 5, 8 | Payment_Mock webhook delivery |
| `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL` | Gemini OpenAI-compatible endpoint, empty, `gemini-flash-latest` | Ops_Copilot LLM |
| `OPS_API_KEY` | empty | Operator bearer |
| `PUBLIC_HOSTNAME`, `ACME_EMAIL`, `ALLOWED_ORIGINS` | `localhost`, empty, `http://localhost:3000` | TLS site and CORS |

### Container images

Every Python process runs from one shared Dockerfile, `docker/python.Dockerfile` (built, task 3.2), built from the repository root:

```text
docker build -f docker/python.Dockerfile --build-arg SERVICE=inventory .
```

- **Build args:** `SERVICE` is the uv package name (`inventory`, `checkout`, `catalog`, `payment-mock`, `notifier`, `ops-copilot`) and is required. `APP` is the default console script; when empty it is `<SERVICE>-api` if that script exists, else `<SERVICE>`. The build fails if the script does not exist. The chosen script is linked as `run-service`, the image's `CMD`. Workers override the command (for example `inventory-worker`, `catalog-projector`).
- **Stages:**
  1. `manifests` keeps only the `pyproject.toml` files of the workspace members, so the dependency layer below is rebuilt only when a manifest changes.
  2. `builder` (`ghcr.io/astral-sh/uv:0.8.4-python3.13-bookworm-slim`) runs `uv sync --frozen --no-dev --no-install-workspace --package $SERVICE` for third-party dependencies, then copies `libs/` and `services/` and runs `uv sync --frozen --no-dev --no-editable --package $SERVICE` to install `common` and the service as wheels. Bytecode is compiled (`UV_COMPILE_BYTECODE=1`) and the uv cache is a BuildKit cache mount.
  3. `runtime` (`python:3.13-slim-bookworm`) copies only `/app/.venv` and runs as the non-root user `app` (UID and GID 10001).
- **Runtime environment:** `PATH` includes `/app/.venv/bin`, `PYTHONUNBUFFERED=1`, `PYTHONDONTWRITEBYTECODE=1`, `SECRETS_DIR=/run/secrets`. Ports 8000 (HTTP) and 9000 (`/metrics`) are exposed. API scripts start Granian through `common.server.serve`.
- **Size:** about 136 MB of virtual environment on top of the slim base for `inventory`; the largest packages are granian, uvloop, cryptography, asyncpg and librdkafka (bundled in confluent-kafka).
- **`.dockerignore`** keeps `.git`, `.kiro/`, `temp/`, `agent_temp/`, `.env*`, `secrets/`, key files, virtual environments, Python and tool caches, `web/` build output and load and chaos results out of the build context. Keys are never baked into images; Compose will mount them.

### Local infrastructure (Compose, task 3.1)

`docker-compose.yml` (project name `blinkut`) runs the data stores and the one-shot setup containers. Application services, the gateway, observability and Toxiproxy are added by later tasks; `docker-compose.prod.yml` will set replicas and CPU limits.

| Service | Image | Host port (127.0.0.1 only) | Notes |
|---|---|---|---|
| `postgres` | `postgres:18.7` | 5432 | Volume `postgres-data` at `/var/lib/postgresql` (the Postgres 18 image keeps `PGDATA` in `18/docker` below it); `shm_size` 1 GB |
| `redis` | `redis:8.12.2-alpine` | 6379 | Volume `redis-data`; AOF with `appendfsync everysec`, no RDB snapshots; `maxmemory` `REDIS_MAXMEMORY` (2 GB) with `volatile-lru`, so only keys with a TTL are evicted; `maxclients` 20000 |
| `redpanda` | `redpandadata/redpanda:v26.3.2` | 9092 (Kafka), 9644 (admin) | Volume `redpanda-data`; single broker, `--smp REDPANDA_SMP` (2), `--memory REDPANDA_MEMORY` (4G), `--reserve-memory 0M`, `--overprovisioned` |
| `redpanda-console` | `redpandadata/console:v3.15.0` | 8080 | Profile `operator` only (`docker compose --profile operator up -d`) |
| `topics-init` | Redpanda image running `rpk` | none | One-shot; see [Event delivery](#event-delivery-outbox-relay-consumers) |
| `migrate` | `ghcr.io/amacneil/dbmate:2.39.0` | none | One-shot, after `postgres` is healthy |

- **Defaults for every container** (YAML anchor `x-defaults`): `restart: unless-stopped` (one-shots `"no"`), `nofile` ulimit 65535 soft and hard, `json-file` logs capped at 5 × 20 MB.
- **Health checks:** Postgres `pg_isready` over TCP on 127.0.0.1 (the entrypoint's temporary init server listens only on the Unix socket, so the check stays red until init scripts finish), Redis `redis-cli ping`, Redpanda `rpk cluster health`, console `/admin/health`.
- **Kafka listeners:** containers use `internal://redpanda:9092`; the host port 9092 maps to the `external` listener (container port 19092), advertised as `127.0.0.1:9092`, so tools on the host can connect.
- **Postgres roles and databases:** `deploy/postgres/init/01-service-databases.sh` runs once on an empty volume. For each of `inventory`, `checkout`, `catalog`, `payments` and `notifier` it creates a login role and a database of the same name owned by that role, and revokes `CONNECT` and `TEMPORARY` from `PUBLIC`, so a service role can reach only its own database. Passwords come from `INVENTORY_DB_PASSWORD` … `NOTIFIER_DB_PASSWORD` and are passed to `psql` as variables, never spliced into SQL text. Changing a password later needs `ALTER ROLE`; the script does not run again. initdb uses UTF-8 with the builtin `C.UTF-8` locale; data checksums are on (the Postgres 18 default).
- **Postgres tuning:** `deploy/postgres/postgresql.conf` is loaded with `-c config_file=...`: `max_connections` 300, `wal_compression` lz4, `synchronous_commit` on, `checkpoint_timeout` 15 min, `max_wal_size` 8 GB, `random_page_cost` 1.1, `track_io_timing` on, `work_mem` 16 MB, `maintenance_work_mem` 512 MB, `effective_io_concurrency` 200, `idle_in_transaction_session_timeout` 60 s (a stuck client cannot hold SKU row locks for long), UTC time zone, slow statements over 500 ms and lock waits logged. `shared_buffers` and `effective_cache_size` come from `POSTGRES_SHARED_BUFFERS` (6 GB) and `POSTGRES_EFFECTIVE_CACHE_SIZE` (16 GB) on the command line.
- **Migrations:** `deploy/postgres/migrate.sh` runs `dbmate --no-dump-schema --wait migrate` once per database, connecting as the owning role, so every table belongs to its service's role. Folders map as `services/<name>/migrations` → database `<name>`, except `services/payment_mock/migrations` → `payments`; `ops_copilot` has no database. A folder without `*.sql` files is skipped. All five folders exist; only `services/inventory/migrations` has migrations so far (tasks 4.1, 4.2 and 4.5), the others stay empty until their service tasks. Later application services will depend on `migrate` and `topics-init` with `condition: service_completed_successfully`.
- **Secrets:** declared at the top level (see [Authentication and keys](#authentication-and-keys)); none of the infrastructure containers mounts one.
- **Required configuration:** the six Postgres passwords are interpolated with `${VAR:?}`, so `docker compose` stops with a clear message when `.env` is missing. Copy `.env.example` to `.env` first.
- **Known gap until task 4.9:** `docker compose up -d --wait` exits with status 1 after the one-shot containers finish, because nothing depends on them yet. Compose accepts a finished one-shot only when another service waits for it with `service_completed_successfully`. Until then, use `docker compose up -d` and `docker compose ps -a`.
- **Image sizes on disk:** `postgres:18.7` 676 MB, `redpanda` 574 MB, `console` 262 MB, `redis` 183 MB, `dbmate` 136 MB (as reported by Docker Desktop).

### Continuous integration (task 5)

`.github/workflows/ci.yml` runs on every push to any branch, on pull requests to `main` and on manual dispatch. A newer run on the same ref cancels the older one. The workflow token is read-only (`contents: read`), checkouts do not keep credentials, and every action is pinned to a release commit SHA. All jobs run on `ubuntu-24.04`, the VM's Ubuntu release.

| Job | Steps |
|---|---|
| `lint` | `astral-sh/setup-uv` with uv 0.8.4 (the version that writes `uv.lock`), uv and Python caches on; `uv sync --locked` (fails if `uv.lock` is stale); `ruff check` with GitHub annotations; `ruff format --check`; `pyright` (strict on `libs/common/src`) |
| `test` (matrix of two) | Same setup, then `pytest -m "not integration" --hypothesis-profile=ci` (unit and property tests, no Docker) and `pytest -m integration --hypothesis-profile=ci` (testcontainers against the runner's Docker). The `ci` profile runs 300 examples per property |
| `images` (matrix of six) | Buildx builds `docker/python.Dockerfile` with `SERVICE` = `inventory`, `checkout`, `catalog`, `payment-mock`, `notifier`, `ops-copilot`, with a GitHub Actions layer cache per service, and loads it without pushing. A smoke step checks that every console script of the package and `run-service` exist and that `<package>.api.main` imports inside the image |
| `gitleaks` | Full-history checkout, gitleaks 8.30.1 from the release tarball with a pinned SHA-256, `gitleaks git` over every commit with `.gitleaks.toml` and redacted output |

`.gitleaks.toml` extends the default gitleaks rules with one allowlist entry: a finding whose matched text contains `whsec_aiopen_r2_test`, the webhook test secret published in the brief. Any other secret fails the scan. No job needs keys from `secrets/`; tests that use keys generate them in memory.

Verified locally: actionlint 1.7.12 with shellcheck reports no issues; ruff, the format check and pyright pass; `pytest -m "not integration"` (8 tests, about 42 s, mostly Property 13) and `pytest -m integration` (Property 12, about 13 s) pass under the `ci` profile; all six images build and pass the smoke step (355 MB each); gitleaks finds nothing in the history with the config, and a probe rule confirmed that the allowlist suppresses only the published secret.

## Shared library `common` (`libs/common`)

Package `common`, imported as `common`. It pins every runtime dependency exactly (`libs/common/pyproject.toml`); services depend only on `common`.

| Module | Status | Content |
|---|---|---|
| `common.server` | built | `serve(target)`: runs Granian (ASGI, one worker process, port 8000, loop `auto`, which picks uvloop on Linux, log level from `LOG_LEVEL`); Granian's loggers propagate to the JSON root handler |
| `common.app` | built | `create_app(service_name, routers, lifespan, *, settings, title, readiness_checks)`, `create_router(**kwargs)`, `OrjsonResponse`, `readiness(app)` |
| `common.metrics` | built | `MetricsMiddleware` (pure ASGI RED metrics by route template), `start_metrics_server(port)`, `route_template(scope)` |
| `common.health` | built | `Readiness` (named async checks with timeout), `health_router(readiness)` with `/healthz` and `/readyz` |
| `common.settings` | built | `ServiceSettings` pydantic-settings base with `log_level`, `access_log_sample` and `metrics_port` |
| `common.logging` | built | `configure_logging(service, level)` (structlog and stdlib as orjson JSON lines), `get_logger(name)` |
| `common.context` | built | Correlation_ID and `TraceContext` contextvars, `parse_traceparent`, `bound_request_context(...)` |
| `common.problems` | built | `ProblemError`, `problem_response(...)`, `install_problem_handlers(app)` for RFC 9457 bodies |
| `common.correlation` | built | `CorrelationMiddleware` (pure ASGI): correlation and trace context, `X-Correlation-ID`, sampled access logs, 500 `INTERNAL` for unhandled exceptions |
| `common.auth` | built | `AuthSettings`, `issue_access_token`, `verify_access_token`, `AccessTokenVerifier` (LRU of verified claims), `ServiceTokenSigner` (per-audience reuse), `ServiceTokenVerifier`, JWKS and key loaders, `install_auth`, `require_user` / `CurrentUser`, `require_service(...)` |
| `common.events` | built | `Envelope[T]`, `EVENT_REGISTRY` with topic and partition key per event type, payload models, `TOPICS`, `make_envelope`, `decode_envelope`, `order_id_for` |
| `common.db` | built | `DatabaseSettings` (`DATABASE_URL`, `DB_POOL_MIN_SIZE`, `DB_POOL_MAX_SIZE`, `QUEUE_BUDGET_MS`); `Database.open(settings, application_name=...)` asyncpg pool with binary orjson codecs for `json` and `jsonb`; `acquire()` and `transaction()` with 429 shedding and 503 on connection loss; `ping()` for readiness; `is_connection_error(exc)` |
| `common.outbox`, `common.inbox` | built | `OutboxWriter.add(conn, event, headers)`, `Inbox.claim(conn, consumer, event_id)`, `OUTBOX_DDL`, `INBOX_DDL` |
| `common.kafka.producer`, `common.kafka.settings` | built | `AIOProducer` (idempotent, `acks=all`, per-message delivery futures, headers), `PRODUCER_CONFIG`, `is_fatal`, `KafkaSettings` (`KAFKA_BOOTSTRAP_SERVERS`) |
| `common.relay` | built | `OutboxRelay` (advisory-lock leader, publish then delete), `advisory_lock_key`, metrics `outbox_backlog` and `outbox_publish_latency_seconds` |
| `common.kafka.consumer` | built | `ConsumerRunner` (per-partition ordered workers, header pre-filter, retries, DLQ, manual offset store, lag and outcome metrics), `Subscription`, `ConsumedEvent`, `create_consumer`, `classify_error`, `TransientError`, `InvalidEventError` |
| `common.limits`, resilience | planned | GCRA limiter, concurrency limiter, circuit breaker, retry |
| `common.dlq` | planned | DLQ list and replay, shared by CLI and Ops_Copilot |
| webhooks, tracing | planned | signature helpers, OpenTelemetry setup |

### App factory (`common.app`, task 2.2)

Every API module builds its app with `app = create_app("<uv package name>", routers, lifespan, title=...)` and its console script calls `serve("<pkg>.api.main:app")`. `create_app`:

1. Reads `ServiceSettings` (or the settings passed in) and calls `configure_logging(service_name, LOG_LEVEL)`.
2. Creates the FastAPI app and installs the problem handlers.
3. Adds the middleware, outermost first: `MetricsMiddleware`, then `CorrelationMiddleware`. Metrics therefore also count the 500 `INTERNAL` that `CorrelationMiddleware` writes for unhandled exceptions.
4. Mounts the health router, then the service's routers.
5. Wraps the service's lifespan: it starts the metrics server, enters the service lifespan, and logs `service.started` and `service.stopped`. Lifespans register readiness checks with `readiness(app).add(name, check)`.

JSON rendering: routes with a return type or response model use FastAPI's Pydantic serializer, which writes JSON bytes in Rust. Untyped routes render with `OrjsonResponse` (orjson, non-string keys allowed). The app default and `create_router(...)` set `OrjsonResponse` as a FastAPI default placeholder, which keeps the Pydantic path for typed routes. Routers must come from `create_router` to get the orjson default, because FastAPI does not apply the app default to routes of a separately created `APIRouter`. Problem details are already orjson bytes.

## Repository layout

```text
libs/common/                      shared library (src/common)                        built (partial)
  tests/                          unit and property tests for common                 built (partial)
services/<name>/                  one uv package per service, src/ layout             built (skeleton)
  src/<pkg>/api/main.py           create_app(...) app + run() entrypoint              built (health only)
  src/<pkg>/worker|projector/     worker entrypoint                                   built (stub exits)
  migrations/                     dbmate SQL per service database                     built (inventory only)
scripts/gen_keys.py               key and JWKS generation                             built
scripts/export_contracts.py, smoke.py                                                 planned
docker/python.Dockerfile          shared multi-stage image, ARG SERVICE (and APP)     built
.dockerignore                     keeps secrets, .env, .kiro, venvs, caches out       built
docker-compose.yml                local stack: data stores, topics-init, migrate     built (infrastructure)
docker-compose.prod.yml, .chaos.yml  production and chaos overrides                   planned
deploy/postgres/                  postgresql.conf, init/ roles script, migrate.sh     built
deploy/redpanda/topics-init.sh    topic creation from the event catalog               built
deploy/                           caddy, grafana, host setup, helm chart              planned
loadtest/, chaos/                 k6 scripts and chaos scripts with results           planned
docs/                             exported OpenAPI, event schemas, AsyncAPI           planned
web/                              Next.js Web_UI                                      planned
pyproject.toml, uv.lock           uv workspace root, ruff, pyright, pytest config     built
conftest.py                       Hypothesis profiles dev (100) and ci (300)          built
.env.example                      every configuration key                             built
.github/workflows/ci.yml          lint, type check, tests, image builds, gitleaks     built
.gitleaks.toml                    gitleaks defaults plus the webhook test secret      built
AGENTS.md                         working rules for agents and contributors           built
ARCHITECTURE.md                   this file                                           built
README.md                         grader-facing guide                                 planned
```

Console entrypoints:

| Package | Entrypoints |
|---|---|
| `inventory` | `inventory-api` (`inventory.api.main:run`), `inventory-worker` (`inventory.worker.main:run`) |
| `checkout` | `checkout-api` (`checkout.api.main:run`), `checkout-worker` (`checkout.worker.main:run`) |
| `catalog` | `catalog-api` (`catalog.api.main:run`), `catalog-projector` (`catalog.projector.main:run`) |
| `payment-mock` (`payment_mock`) | `payment-mock` (`payment_mock.api.main:run`) |
| `notifier` | `notifier` (`notifier.api.main:run`) |
| `ops-copilot` (`ops_copilot`) | `ops-copilot` (`ops_copilot.api.main:run`) |

## Key decisions and trade-offs

Each entry gives the decision, the reason and the cost accepted.

1. **Python 3.13, FastAPI, Granian with uvloop, orjson, asyncpg, no ORM.** User choice; the hot paths are I/O bound and Rust- or C-backed server, JSON and driver remove most interpreter overhead. Cost: Python CPU on the reserve path is the last bottleneck at 10x.
2. **One process per container, scaled with Compose replicas.** Maps one to one to Kubernetes pods and avoids multiprocess metric workarounds. Cost: more containers to run.
3. **Postgres 18 as the source of truth, one database and role per service on one server.** Durable, transactional outbox, row locks give linearizable per-SKU decisions. Cost: a single Postgres server is a shared failure point on the VM.
4. **Per-SKU micro-batching plus one PL/pgSQL call per batch.** One row lock and one commit serve up to 256 reservations, which removes row-lock convoys on a hot SKU. Cost: stock logic lives partly in SQL.
5. **Per-replica sold-out flag with 250 ms TTL.** 409 without I/O. Cost: a brief false 409 is possible, never an oversell.
6. **Redpanda single broker, confluent-kafka asyncio client.** Kafka API with per-key order and replay, no JVM. Cost: replication factor 1 on one VM; production would use 3 brokers.
7. **Custom polling outbox relay with advisory-lock leadership.** Debezium needs Kafka Connect on the JVM, and `LISTEN/NOTIFY` takes a global lock at commit. Cost: up to 20 ms extra event latency when idle.
8. **Ed25519 JWTs with one key per service.** Verifiers cannot mint tokens, and each service has least privilege. Cost: key distribution through `secrets/`.
9. **dbmate plain SQL migrations, one folder per database.** Explicit SQL, small binary, one-shot container.
10. **Service identities use the uv package names, with hyphens (`payment-mock`, `ops-copilot`).** One name is used for the package, JWT `iss`, JWKS `kid` and key file (`service-payment-mock.pem`); Python import names use underscores (`payment_mock`, `ops_copilot`). (Task 1.2)
11. **The shared library is named `common`** (package and import name), renamed from `blinkut-common` / `blinkut_common` to keep imports short. (Task 1.2)
12. **`uvloop` carries the marker `sys_platform != 'win32'`.** uvloop does not support Windows; the marker lets the workspace sync on Windows dev machines. Granian's `auto` loop picks uvloop on Linux. (Task 1.2)
13. **OpenTelemetry exports over OTLP/HTTP (`opentelemetry-exporter-otlp-proto-http`), not gRPC.** Avoids the large `grpcio` dependency; Alloy receives on port 4318. (Task 1.2)
14. **Ruff TID251 bans `common.kafka.producer` and `confluent_kafka` in `**/api/**`.** Enforces "handlers write to the outbox, never publish" at lint time; the rule is ignored outside `api` packages. (Task 1.2)
15. **`gen_keys.py` also generates the Admission_Pass HMAC secret (`admission-pass.key`).** All secrets come from one script and one directory; nothing secret lives in `.env.example`. Re-runs keep existing keys so tokens stay valid; `--rotate` replaces them. (Task 1.3)
16. **Payment_Mock delivery settings use the `WEBHOOK_` prefix** (`WEBHOOK_MIN_DELAY_S`, `WEBHOOK_MAX_DELAY_S`, `WEBHOOK_MAX_ATTEMPTS`, `WEBHOOK_DELIVERY_TIMEOUT_S`), where the design text says `MIN_DELAY`, `MAX_DELAY`, `MAX_ATTEMPTS`. All services read one shared `.env`, so unprefixed names would be ambiguous. (Task 1.3)
17. **Unhandled exceptions become problem details inside `CorrelationMiddleware`, not in a Starlette `Exception` handler.** Starlette runs `Exception` handlers in its outermost middleware, outside ours, where the request context is already gone and the response would miss `X-Correlation-ID`. Cost: the middleware must be installed for the 500 body to be a problem document. (Task 2.1)
18. **Problem `type` values are URNs (`urn:blinkut:problem:<code>`).** They are stable identifiers without a documentation site to host them. Cost: they cannot be dereferenced. (Task 2.1)
19. **Inbound `X-Correlation-ID` values are validated** (`[A-Za-z0-9._:-]`, at most 128 characters) and replaced by a new UUIDv7 otherwise, so clients cannot inject log content or oversized ids. (Task 2.1)
20. **Middleware-created traces use flags `00` (not sampled).** Head sampling at 10% is decided by the OpenTelemetry setup in the tracing task; until then the ids only link log lines. (Task 2.1)
21. **One image per service package, chosen at build time, with the process chosen by command.** `ARG SERVICE` selects the uv package; `ARG APP` (default `<SERVICE>-api`, else `<SERVICE>`) selects the default console script, checked at build time. API and worker of one package share an image and differ only in `command`. Workspace packages are installed non-editable, so the runtime stage contains only the virtual environment, not the source tree. Cost: one image build per package. (Task 3.2)
22. **The uv builder image is pinned to the uv version that writes `uv.lock` (0.8.4).** Builds stay reproducible with `--frozen`; bump the tag together with local uv. (Task 3.2)
23. **Token lifetimes are checked by `common.auth`, not PyJWT, against an injectable clock.** The LRU cache and the verifier then share one expiry rule (`now < exp + leeway`), and tests can issue and verify at fixed times. PyJWT still checks signature, algorithm, `iss`, `aud` and required claims. (Task 2.3)
24. **Service_Token keys are selected by the JWT header `kid`, which must equal `iss`.** The allowed-caller check runs on the header before any signature work, so disallowed callers cost one base64 decode. Service_Tokens are not cached on the verifier side (about 120 µs each on the internal attach path). (Task 2.3)
25. **Verifiers live on `app.state`, installed by `install_auth(app, ...)`.** Routers can declare `require_user` and `require_service(...)` at import time while keys load at startup. Cost: a missing `install_auth` surfaces as a 500 on the first authenticated request, not at import. (Task 2.3)
26. **One registry (`common.events.EVENT_REGISTRY`) owns every event's topic, partition key, schema version and payload model.** Producers, consumers and the planned contract export (JSON Schemas, AsyncAPI) read the same models, so schemas cannot drift from the code. `aggregate_id` defaults to the partition key, so the inventory aggregate is the SKU (`store_id:product_id`), which commands also target. (Task 2.5)
27. **Payload models ignore unknown fields but validate what they know** (positive `qty`, non-negative paise and counters, snapshot sum equal to `total`, aware timestamps, finite coordinates). Consumers tolerate added fields, and a corrupt snapshot fails validation and goes to the DLQ instead of reaching the read model. (Task 2.5)
28. **`ORDER_NAMESPACE` is `uuid5(NAMESPACE_URL, "urn:blinkut:order")`, defined in `common.events`.** Every service derives the same order id from a reservation id. Changing it would change every order id, so it is fixed. (Task 2.5)
29. **Granian runs one worker process per container, and the metrics server starts in the app lifespan.** Granian always serves from a child process, so a metrics server started in `run()` would expose the wrong process's registry. Starting it in the lifespan puts `/metrics` in the serving process with the default registry, without prometheus-client multiprocess mode. Cost: a respawned worker rebinds port 9000 and its counters start again from zero, which Prometheus `rate()` handles. (Task 2.2)
30. **Typed routes use FastAPI's Pydantic JSON serializer; untyped routes use our own `OrjsonResponse`.** FastAPI 0.168 deprecates its `ORJSONResponse` because the Pydantic path writes JSON bytes in Rust and is faster for typed routes. Setting `OrjsonResponse` as a default placeholder (`Default(...)`) keeps that path and still renders untyped dicts with orjson. Cost: routers must be created with `create_router` to inherit the orjson default. (Task 2.2)
31. **Granian's loggers are reconfigured through `log_dictconfig` to propagate to the root handler.** Granian applies its own plain-text logging config in the main and worker processes after our import-time `configure_logging`. Without the override, its startup and error lines would not be JSON. (Task 2.2)
32. **A failing `/readyz` answers 503 problem details (`NOT_READY`) with per-check results.** It follows the error convention, and orchestrators only read the status code. Check results are `ok`, `failed` or `timeout`, never exception text, because the endpoint has no auth. (Task 2.2)
33. **Database shed and outage errors are `ProblemError` subclasses (`DatabaseOverloaded`, `DatabaseUnavailable`) raised by `common.db`.** Handlers need no error handling of their own, and workers can treat them as transient through `is_connection_error`. Connection loss covers asyncpg connection errors (class 08), server shutdown and overload codes (57P01, 57P02, 57P03, 53300), socket errors, and asyncpg client errors on a connection the server already dropped. Cost: the last case is reported as 503 rather than 500. (Task 2.7)
34. **`json` and `jsonb` use binary orjson codecs, and `bytes` parameters count as already-encoded JSON.** The outbox stores `envelope.to_bytes()` without a second encode, and reads return Python objects. Postgres still validates the JSON and normalizes `jsonb` (key order, whitespace), so the stored payload is equivalent, not byte-identical, to the envelope bytes. (Task 2.7)
35. **`asyncpg-stubs` (dev dependency, matched to asyncpg 0.32) types asyncpg** so `libs/common/src` stays clean under pyright strict mode. (Task 2.7)
36. **`common.kafka.producer.AIOProducer` is our own asyncio wrapper over `confluent_kafka.Producer`, not the library's `confluent_kafka.aio.AIOProducer`.** In confluent-kafka 2.16 the library class raises `NotImplementedError` for message headers, and the outbox rows carry the headers consumers filter on. Cost: one extra thread per producer to poll delivery reports. (Task 2.8)
37. **The relay reads and deletes outbox rows on the connection that holds the advisory lock.** Leadership and publishing end together when that connection drops, so a stale leader cannot keep deleting while another instance publishes. After a failed delivery only the acknowledged prefix is deleted, so rows behind the failure are resent in id order and consumers dedupe the copies. Cost: the relay does not use the service's pool. (Task 2.8)
38. **The consumer runner's poll loop is the only caller of the consumer; partition workers only record completed offsets and retry state.** librdkafka serializes consumer calls from different threads, so a worker calling `store_offsets` could wait behind a blocking `consume` or deadlock with a rebalance callback that waits for that worker. The poll loop keeps polling while a partition retries, so the group never evicts the consumer during a database outage. Cost: offsets are stored up to one poll interval (200 ms) after the handler finished; a crash in that window only redelivers messages the Inbox or version guard already dedupes. (Task 2.9)
39. **Handler retries back off from 50 ms doubling with a 1.6 s cap; with the default 5 retries the delays are 50, 100, 200, 400 and 800 ms.** This reads the design's "5 retries (50 ms → 1.6 s)" as base and cap; `x-attempts` counts handler calls (6 before a DLQ). Transient errors use a separate jittered backoff (100 ms to 5 s) and never count as attempts. (Task 2.9)
40. **The runner takes its DLQ publisher as a protocol (`DeadLetterProducer`) matching `AIOProducer.produce`, not a concrete producer.** Workers pass the process's shared `AIOProducer`, and brokerless tests pass a fake. The same goes for the consumer (`KafkaConsumer` protocol, satisfied by `AIOConsumer`), so the per-partition scheduling can be tested without Redpanda. (Task 2.9)
41. **Compose publishes infrastructure ports on 127.0.0.1 only.** Docker publishes ports through its own iptables rules, which bypass host firewalls such as ufw, so binding all interfaces would expose Postgres, Redis and Redpanda on the VM. Cost: other machines cannot reach them; use an SSH tunnel. (Task 3.1)
42. **The Postgres cluster uses the builtin `C.UTF-8` locale.** Text comparison and `ORDER BY` follow code point order, the same order as Python's `str` comparison, so SKU lock order sorted in Python or in SQL agrees, and indexes do not depend on glibc collation versions. Cost: no language-aware sorting of names. (Task 3.1)
43. **Topic auto-creation is off, and `topics-init` never changes partition counts.** A typo in a topic name fails at once instead of creating a one-partition topic with default retention. Adding partitions would remap keys and break per-SKU order, so it stays a deliberate operator action. (Task 3.1)
44. **One `migrate` container applies dbmate to every database, connecting as each database's owning role.** Tables belong to the service role without `GRANT` scripts, and one `service_completed_successfully` dependency gates all services. Cost: role passwords go into connection URLs and must use URL-safe characters. (Task 3.1)
45. **Memory sizing (`POSTGRES_SHARED_BUFFERS`, `POSTGRES_EFFECTIVE_CACHE_SIZE`, `REDIS_MAXMEMORY`, `REDPANDA_SMP`, `REDPANDA_MEMORY`) comes from `.env`, with VM values as defaults.** One Compose file serves the 32 GB VM and smaller laptops. The other Postgres settings live in `postgresql.conf`. (Task 3.1)
46. **Redis uses AOF with `appendfsync everysec` and `volatile-lru` eviction.** Waiting-room state survives a Redis restart with at most about 1 s of writes lost, and keys without a TTL are never evicted; when memory is full, writes to them fail instead. Cache and rate-limit keys carry TTLs and are evicted first. (Task 3.1)
47. **Inventory SQL functions live in a schema named `inventory`, tables in `public`, and the database's default `search_path` is pinned to `public`.** The design calls the function `inventory.reserve_batch`; since the role has the same name, the default `"$user", public` path would put later unqualified tables, and dbmate's `schema_migrations` lookup, into that schema and break re-runs. Functions also set their own `search_path`. Cost: one non-obvious database setting, made by the migration itself. (Task 4.1)
48. **`reserve_batch` takes one array per entry field (`uuid[]`, `integer[]`, `text[]`) and returns one row per entry with the SKU snapshot repeated.** asyncpg sends typed arrays in binary without JSON encoding, and the caller maps rows back to waiting requests by `ord`. The batcher supplies reservation ids and per-request correlation ids and traceparents, so events carry each request's context. (Task 4.1)
49. **The per-user limit counts only reservations of the SKU's current `epoch`.** A re-seed resets the counters and releases active holds, so earlier confirmed reservations no longer count against the new stock. (Task 4.1)
50. **A batch without grants writes nothing and does not bump `version`; an unknown SKU returns no rows.** All-refused batches during a sell-out then cost one row lock and no WAL, and the caller turns an empty result into 404. (Task 4.1)
51. **Reservation transitions are PL/pgSQL functions that build their events in SQL, like `reserve_batch`.** Each transition is one round trip with its outbox row in the same statement sequence, and the SQL is exactly what the reference-model property tests exercise. The envelope shape is duplicated in SQL (`inventory.write_event`); the check that every outbox payload parses with `common.events` keeps the two in line. (Task 4.2)
52. **Re-reserve also applies the per-user limit, and commands for a reservation attached to another order are refused.** Without the limit check, expire-then-reserve-again plus a late payment could exceed `per_user_limit`. Order ids derive from reservation ids, so a mismatch indicates a bug: confirm answers `confirm_failed` (`order_mismatch`, so the paying order is refunded) and release is ignored, so it never frees another order's stock. (Task 4.2)
53. **Attach treats `PENDING_PAYMENT` as idempotent only while unexpired, and `CONFIRMED` always, for the same order.** A retry after the hold lapsed gets 409 instead of creating an order whose stock the sweeper is about to return. (Task 4.2)
54. **The sold-out flag remembers the last seen `available` and refuses only larger requests.** The design sets the flag on any stock refusal; refusing every request after a partial refusal (5 asked, 3 left) would turn away satisfiable small requests for 250 ms. With `available = 0` the flag refuses everything, as designed. (Task 4.3)
55. **Unknown SKUs are cached negatively for the sold-out flag's TTL, with no positive cache.** `reserve_batch` already tells an unknown SKU (no rows) from a refusal, so only repeated requests for unknown SKUs need the cache. The short lifetime means a SKU created by eval setup on another replica becomes reservable within 250 ms. (Task 4.3)
56. **A reserve request leaves the queue at its deadline, but once sent it waits for its result.** Abandoning a sent request could commit a reservation nobody receives. Its wait is bounded by `RESERVE_CALL_TIMEOUT_MS` instead, a new setting not in the design: without it, one stuck call would block the SKU's lane on that replica. Cost: after a timeout the batch answers 503 even if its grants committed; those holds expire with their TTL. (Task 4.3)
57. **The batch call runs in autocommit, not in `Database.transaction()`.** `reserve_batch` is one statement, so its implicit transaction is atomic and the batch costs one round trip instead of three (`BEGIN`, call, `COMMIT`). (Task 4.3)
58. **CI runs the gitleaks CLI from its release tarball (checksum pinned), not `gitleaks/gitleaks-action`.** The CLI is MIT licensed, while the action has its own end-user licence that requires a key for organization repositories. Cost: the version and checksum are bumped by hand. (Task 5)
59. **CI pins actions to commit SHAs and uv to 0.8.4.** A moved tag cannot change what runs, and CI resolves dependencies with the same uv as local development and the image builder. Cost: updates are manual edits. (Task 5)
60. **Every CI run uses the Hypothesis `ci` profile (300 examples).** The whole suite takes about a minute under it, so there is no need to keep 300 examples for scheduled runs only. (Task 5)
61. **Reusing a reserve `Idempotency-Key` with a different `qty` answers 422 `IDEMPOTENCY_KEY_REUSED`; the key's scope is user, store and product.** This matches checkout's rule for a reused key with a different body, and needs no request hash: the replayed reservation already carries its `qty`, and the scope (`user_id`, `store_id`, `product_id`, key) is that of the `reservations_idem` index, so another store or product under the same key is a separate request. Refusals store nothing, so a client may retry a 409 with the same key. A replay returns the reservation's current state (its `expires_at` moves when checkout attaches it) and marks itself with `Idempotent-Replayed: true`. Cost: two requests with one key and different quantities queued in the same batch share the first one's result, so the second gets 422 if that was a grant, or the first one's 409. (Task 4.4)
62. **`RESERVE_MAX_QTY` is checked in the handler, not in the Pydantic model.** The limit comes from settings loaded in the lifespan, and the module must import without configuration. The handler raises a `RequestValidationError`, so the 422 body has the same `errors` shape as the model's checks. Cost: the OpenAPI schema shows only the lower bound. (Task 4.4)
63. **The reserve body accepts JSON numbers for `store_id` and `product_id` and converts them to strings; `qty` must be a JSON integer.** The brief fixes the paths but not the id types, so a client that sends numeric ids still works, while a `qty` of `"2"`, `2.5` or `true` is rejected instead of silently coerced. (Task 4.4)
64. **The inventory API's resources live in one `InventoryRuntime` on `app.state`, created by the lifespan and read through a FastAPI dependency.** Import stays free of side effects (CI imports the app without keys or a database), and later inventory routes reach the same pool and batcher. (Task 4.4)
65. **Eval setup emits one `reservation.released` (reason `reseed`) per reservation it releases.** The checkout saga and notifier then learn at once that an attached hold is gone, instead of waiting for the payment deadline, and the read model is unaffected because every event carries the same final snapshot and version. Cost: re-seeding after a large hammer writes one outbox row per active hold in the same transaction. (Task 4.5)
66. **Eval setup locks reservations committed after its first lock step with `NOWAIT` and retries the whole call on a conflict.** Such a reservation can be held by a confirm, release or sweep that waits for the SKU lock the seed already holds; waiting for it would deadlock (Postgres would abort one side after `deadlock_timeout`). Failing fast and retrying keeps the reservation-before-SKU lock order on the retry. Cost: up to five attempts, then 503 `SEED_BUSY`. (Task 4.5)
67. **`stores` and `products` get a `version` column, bumped on every upsert, as the `aggregate_version` of `store.upserted` and `product.upserted`.** The envelope requires a version and the catalog keeps one per store and product, so the projector can ignore older upserts from the compacted topic. (Task 4.5)
68. **Oversell_Count is computed from the current epoch's reservation rows, not from the counters.** The `CHECK` constraints keep `held + confirmed <= total` on the counters, so a counter-based count would always be 0; summing the rows checks the counters against an independent record. (Task 4.5)
69. **`EVAL_ENABLED` is read at import by a settings class without required keys (`InventoryRouteSettings`), it defaults to off, and only the value `true` turns it on.** The router is then absent when the flag is off, import still needs no configuration, and the app agrees with the gateway's exact-match rule. (Task 4.5)
70. **Eval and demo users are only token subjects (UUIDv7) with a name claim; there is no user table.** The spec needs ids and valid tokens, not accounts, and eval setup can issue 10,000 tokens without database writes (in a worker thread, so the event loop keeps serving). (Task 4.5)
71. **Attach returns the reservation's price and amount (`unit_price_paise`, `amount_paise`) along with store, product and qty.** Checkout builds the order from this one answer, with the price captured at reserve time, and needs no catalog lookup on the hot path. A repeat for the same order answers the same shape with `Idempotent-Replayed: true`, so a checkout retry after a lost response rebuilds the same order. (Task 4.6)

Known limits at 10x: hot-row commit latency on one SKU (next step: split stock into buckets), single Postgres and single broker, one outbox relay leader per service, and Python CPU on the reserve path.

## Implementation status

### Built

| Task | What exists |
|---|---|
| 1.1 | Git repository on `main` with remote `origin`; `.gitignore` (scratch dirs, `.kiro/`, `.env`, `secrets/`, Python, Node, k6 and IDE artefacts); `.gitattributes` forcing LF for `*.sh`, `*.sql`, `*.lua`; `AGENTS.md`; this `ARCHITECTURE.md` |
| 1.2 | uv workspace (`libs/*`, `services/*`) with exact runtime pins in `libs/common`; ruff (including TID251), pyright (strict on `libs/common/src`) and pytest config with markers `unit`, `property`, `integration`; Hypothesis profiles in `conftest.py`; package skeletons for `common` and all six services. Each API is an empty FastAPI app started by `common.server.serve` on port 8000; worker and projector entrypoints exit with "not implemented yet" |
| 1.3 | `.env.example` with every configuration key; `scripts/gen_keys.py` generating the identity key, one Ed25519 key per service, `admission-pass.key` and `jwks.json` |
| 2.1 | `common.settings` (`ServiceSettings` base), `common.logging` (structlog and stdlib JSON lines via orjson), `common.context` (Correlation_ID and W3C trace context in contextvars), `common.problems` (RFC 9457 handlers for `ProblemError`, HTTP errors and validation errors), `common.correlation` (`CorrelationMiddleware`: `X-Correlation-ID`, `traceparent`, sampled access logs, 500 `INTERNAL`). Wired into every API by the app factory (task 2.2) |
| 2.2 | `common.metrics` (`MetricsMiddleware` with RED metrics by route template, `start_metrics_server` on `METRICS_PORT` 9000), `common.health` (`/healthz`, `/readyz` with pluggable `Readiness` checks), `common.app` (`create_app`, `create_router`, `OrjsonResponse`), `common.server` (Granian with one worker, `auto` loop, JSON Granian logs), `METRICS_PORT` in `ServiceSettings`. All six API entrypoints build their app with `create_app` and serve only `/healthz`, `/readyz` and the OpenAPI docs |
| 2.5 | `common.events`: generic `Envelope[T]` with UUIDv7 ids, orjson encoding and registry-based decoding; `EVENT_REGISTRY` with topic, partition key and schema version for all 15 inventory, catalog, command and order event types; payload models with `StockSnapshot`; `TOPICS` and `dlq_topic`; `make_envelope` (correlation id from context), `kafka_headers()`; `ORDER_NAMESPACE` and `order_id_for`. Library code only; no service produces or consumes events yet |
| 2.6 | Property test 15 in `libs/common/tests/test_events_property.py`: Hypothesis strategies for all 15 payload types; envelope bytes round trip and topic and partition-key derivation per event family |
| 2.3 | `common.auth`: EdDSA Access_Token issue and verify with an LRU of verified claims, `ServiceTokenSigner` with per-audience reuse, `ServiceTokenVerifier` against `jwks.json`, key and JWKS loaders, `AuthSettings`, `install_auth`, `require_user` / `CurrentUser` and `require_service(...)` FastAPI dependencies answering 401 problem details. Used by `POST /api/cart/reserve` since task 4.4 and the internal attach endpoint since task 4.6 |
| 2.4 | Property 11 test for `common.auth` (`libs/common/tests/test_auth_properties.py`, marker `property`): Access_Token round trip, modified, expired, other-audience and foreign-key rejection, Service_Token audience, caller and lifetime checks. The eval-setup clause is covered when the eval endpoint lands |
| 2.7 | `common.db` (asyncpg pool with orjson `json`/`jsonb` codecs, acquire bounded by `QUEUE_BUDGET_MS` → 429 `OVERLOADED`, connection loss → 503 `DATABASE_UNAVAILABLE`, transaction helper, `ping()`), `common.outbox` (`OutboxWriter`) and `common.inbox` (`Inbox`) with the `outbox` and `inbox` table DDL. `inventory-api` opens its pool with it since task 4.4 |
| 2.8 | `common.kafka.producer` (`AIOProducer` with the idempotent `acks=all` lz4 config and per-message delivery futures), `common.kafka.settings` (`KafkaSettings`) and `common.relay` (`OutboxRelay`: advisory-lock leadership, batches of 1,000 in id order, delete after ack, acknowledged-prefix retry, `outbox_backlog` and `outbox_publish_latency_seconds`). Library code only; no worker runs the relay yet |
| 2.9 | `common.kafka.consumer`: `create_consumer` (`AIOConsumer` with manual offset store), `ConsumerRunner` (one poll loop, per-partition worker tasks in offset order, header pre-filter, transient retries with partition pause, 5 handler retries then `<topic>.dlq` with `x-*` error headers, validation errors to the DLQ at once, backpressure by pause and resume, revoke handling, correlation and trace context from headers, `consumer_events_total`, `consumer_handle_seconds`, `consumer_lag`). Library code only; no worker runs a consumer yet |
| 3.2 | `docker/python.Dockerfile`: shared multi-stage image (`ARG SERVICE`, optional `ARG APP`), uv builder with `uv sync --frozen --no-dev --package`, non-editable install with compiled bytecode, `python:3.13-slim-bookworm` runtime as non-root UID 10001, `CMD` running the package's console script; `.dockerignore` |
| 3.1 | `docker-compose.yml` with Postgres 18.7, Redis 8.12, a single Redpanda 26.3 broker, redpanda-console (profile `operator`), one-shot `topics-init` and `migrate`; health checks, `nofile` 65535, capped logs, named volumes, loopback-only host ports, top-level secrets for every key file. `deploy/postgres/` (`postgresql.conf`, `init/01-service-databases.sh` for the five roles and databases, `migrate.sh`), `deploy/redpanda/topics-init.sh` (eight topics, auto-creation off), empty `services/<name>/migrations/` folders. Verified locally: stack healthy, topics and retention as listed, roles isolated, dbmate applies a migration as the owning role |
| 4.1 | Inventory migration `services/inventory/migrations/20261223000000_create_inventory.sql`: `stores`, `products`, `inventory` (counter `CHECK`s, fillfactor 50), `reservation_status` enum, `reservations` with three partial indexes, `store_neighbors`, `outbox`, `inbox`; schema `inventory` with the PL/pgSQL `inventory.reserve_batch` (SKU lock, replays, per-user limit, greedy allocation, one version bump, `HELD` inserts, one `reservation.created` outbox row per grant with the snapshot, per-entry outcomes). Called by the SKU batcher (task 4.3) |
| 4.2 | Inventory migration `services/inventory/migrations/20261223000100_reservation_transitions.sql`: PL/pgSQL `inventory.attach_reservation`, `inventory.confirm_reservation` (with re-reserve), `inventory.release_reservation`, `inventory.expire_due` (`SKIP LOCKED`, sorted SKU updates, one version bump per SKU) and the event helper `inventory.write_event`; result events `reservation.confirmed`, `reservation.confirm_failed`, `reservation.released`, `reservation.expired` with snapshot and `has_order`. Attach is called by the internal attach endpoint (task 4.6); the others have no Python caller yet |
| 4.3 | `inventory.batcher.ReserveBatcher`: one lane and drain task per SKU with at most one `inventory.reserve_batch` call in flight, batches up to `RESERVE_BATCH_MAX_SIZE`, shared futures for duplicate idempotency keys, queue deadline → 429 `OVERLOADED`, call timeout → 503, sold-out flag (`SOLD_OUT_FLAG_TTL_MS`, refuses requests above the last seen `available`), negative cache for unknown SKUs → 404 `NOT_FOUND`; `inventory.settings.InventorySettings`; `RESERVE_CALL_TIMEOUT_MS` in `.env.example`. Used by `POST /api/cart/reserve` since task 4.4 |
| 4.4 | `POST /api/cart/reserve` in `inventory.api.reserve`: Access_Token auth, body and `Idempotency-Key` validation (422, `qty` up to `RESERVE_MAX_QTY`), 201 `{reservation_id, store_id, product_id, qty, expires_at}`, replays with `Idempotent-Replayed: true`, 422 `IDEMPOTENCY_KEY_REUSED`, 404 `NOT_FOUND`, 409 `SOLD_OUT` / `PURCHASE_LIMIT`, 429 and 503 with `Retry-After`. `inventory.api.runtime`: lifespan with the token verifier, `Database` pool, one `ReserveBatcher` and the `postgres` readiness check; `InventoryApiSettings` |
| 4.5 | `POST /api/eval/setup` and `GET /api/eval/stats` (`inventory.api.eval_hooks`, mounted only when `EVAL_ENABLED` is `true`) and `POST /api/auth/demo-login` (`inventory.api.demo_login`); `inventory.seed` (`seed_sku` with lock-conflict retries, `sku_stats` with Oversell_Count from reservation rows); `inventory.identity` (UUIDv7 users with Access_Tokens); migration `20261223000200_eval_seed.sql` with `inventory.seed_sku`, `inventory.write_catalog_event` and `version` on `stores` and `products`; identity key loaded in the lifespan; `InventoryRouteSettings` |
| 4.6 | `POST /internal/reservations/{reservation_id}/attach` (`inventory.api.attach`, `inventory.attach`): Service_Token from caller `checkout` (verifier installed in the lifespan), body `{order_id, user_id}`, 200 with reservation details, price, amount and the new expiry (`PAYMENT_WINDOW_S + RESERVATION_GRACE_S`, now in `InventoryApiSettings`), idempotent repeat with `Idempotent-Replayed: true`, 404 `NOT_FOUND`, 409 `RESERVATION_NOT_ACTIVE`, 401, 422, 429, 503 |
| 2.10 | Property 13 test for `common.kafka.consumer` (`libs/common/tests/test_consumer_ordering_property.py`, marker `property`): brokerless fakes for the consumer and DLQ producer; per-partition handler order, retries and dead-lettering in offset order, and offsets stored only after earlier messages finished |
| 2.11 | Property 12 test for `common.inbox` (`libs/common/tests/test_inbox_property.py`, markers `property` and `integration`): duplicate, rolled-back and concurrent deliveries against Postgres 18.7 in testcontainers apply each event once per consumer. Dev dependency `testcontainers` |
| 5 | GitHub Actions workflow `.github/workflows/ci.yml`: `lint` (`uv sync --locked` with cache, ruff check, ruff format check, pyright), `test` (pytest without and with the `integration` marker under the Hypothesis `ci` profile, testcontainers on the runner's Docker), `images` (Buildx build and smoke check of all six service images with a per-service layer cache, no push), `gitleaks` (full history, checksum-pinned CLI); `.gitleaks.toml` allowing only the published webhook test secret. Not yet run on GitHub (nothing is pushed) |

Only the inventory database schema, `inventory.reserve_batch`, `inventory.seed_sku` and the reservation transition functions exist on the database side; the SKU batcher (behind `POST /api/cart/reserve`) and `inventory.seed` (behind the eval hooks) are the only Python code that calls the inventory database. The business routes are reserve, eval setup and stats, demo login and the internal attach, all in `inventory-api`; confirm, release and the expiry sweep still have no Python caller. Outbox rows are written but no relay, consumer, worker or deployment runs yet. The image builds and starts the API apps under Granian with health endpoints and `/metrics` on port 9000. The Compose stack runs only the data stores and the one-shot setup containers; no application service is wired into it. The CI workflow exists but has not run on GitHub yet.

### Planned

Everything else in this document, in task order:

- Day 1: Inventory_Service (command consumer, sweeper, Compose wiring and tests).
- Day 2: Payment_Mock, Checkout_Service, Catalog_Service, Notification_Worker, local gateway routing.
- Day 3: spike protection, observability stack, contract docs, k6 suite, production Compose, TLS gateway and first VM deployment.
- Day 4: Ops_Copilot, DLQ tooling, festival seeding, Fulfilment_Router, Restock_Advisor, chaos suite, Helm chart, Web_UI, full deployment with load and chaos runs, README.
- Day 5: grader dry run and final polish.

## Change log

One entry per completed task, newest last.

- **1.1** (2026-12-22): Initialised the Git repository, ignore rules, `.gitattributes` and `AGENTS.md`. Follow-up: added this `ARCHITECTURE.md` and the rule that every task updates it.
- **1.2** (2026-12-22): Created the uv workspace with `common` and six service packages, console entrypoints and empty FastAPI apps; pinned runtime dependencies; added the TID251 outbox rule, uvloop Windows marker and OTLP/HTTP exporter. Renamed the shared library from `blinkut-common` to `common`.
- **1.3** (2026-12-22): Added `.env.example` with every configuration key and `scripts/gen_keys.py` for Ed25519 identity and service keys, the Admission_Pass HMAC secret and `jwks.json`. Webhook delivery settings use the `WEBHOOK_` prefix.
- **2.1** (2026-12-22): Added the first `common` modules: `ServiceSettings`, JSON logging for structlog and stdlib, request context (Correlation_ID, W3C trace context), RFC 9457 problem handlers with URN `type` values, and the pure ASGI `CorrelationMiddleware` that also turns unhandled exceptions into 500 `INTERNAL`.
- **2.2** (2026-12-22): Added the app factory `create_app` (logging, `MetricsMiddleware` outside `CorrelationMiddleware`, problem handlers, health router, lifespan that starts the per-process metrics server), RED metrics by route template, `/healthz` and `/readyz` with pluggable checks, `OrjsonResponse` as a default placeholder, and JSON Granian logs. All six APIs now build their app with `create_app`.
- **2.3** (2026-12-22): Added `common.auth`: Ed25519 Access_Tokens with an LRU of verified claims, per-audience Service_Tokens verified by caller `kid` against `jwks.json`, `AuthSettings`, key loaders and the `require_user` / `require_service` dependencies (401 problem details with `WWW-Authenticate`).
- **2.4** (2026-12-22): Added `libs/common/tests/test_auth_properties.py` (Property 11: token issue and verify round trip and rejection cases). No code changes; `common.auth` passed under the `dev` and `ci` Hypothesis profiles.
- **2.5** (2026-12-22): Added `common.events`: the generic event envelope, payload models for all 15 event types, `EVENT_REGISTRY` with topic and partition key per type, the topic catalog in code and `ORDER_NAMESPACE`. Inventory events default their aggregate version to the stock snapshot version.
- **2.6** (2026-12-22): Added `libs/common/tests/test_events_property.py` (Property 15: envelope round trip and keying across all 15 event types). No changes to `common.events` were needed.
- **2.7** (2026-12-22): Added `common.db` (asyncpg pool with binary orjson codecs, acquire bounded by `QUEUE_BUDGET_MS` that sheds with 429 `OVERLOADED`, connection loss mapped to 503 `DATABASE_UNAVAILABLE`, transaction helper, readiness ping), `OutboxWriter` and `Inbox`, and documented the `outbox` and `inbox` table shape every service migration must use. Added the `asyncpg-stubs` dev dependency.
- **3.2** (2026-12-22): Added the shared multi-stage `docker/python.Dockerfile` (uv 0.8.4 builder, non-editable install with compiled bytecode, slim non-root runtime, `SERVICE` and `APP` build args selecting the console script) and `.dockerignore`.
- **2.8** (2026-12-22): Added the Kafka producer (`common.kafka.producer.AIOProducer`, our own asyncio wrapper because the library's async producer rejects headers), `KafkaSettings` and the outbox relay (`common.relay.OutboxRelay`: advisory-lock leader reading and deleting on its lock connection, delete after ack, acknowledged-prefix retry, backlog and publish-latency metrics).
- **2.9** (2026-12-22): Added the consumer runner (`common.kafka.consumer`): one poll loop owning the `AIOConsumer` with manual offset store, per-partition worker tasks in offset order, header pre-filter, transient retries with partition pause, handler retries then `<topic>.dlq`, backpressure, revoke handling, context restore from headers and the `consumer_*` metrics. The DLQ producer and the consumer are injected through protocols, so tests need no broker.
- **3.1** (2026-12-22): Added `docker-compose.yml` with Postgres 18, Redis 8, a single Redpanda broker, redpanda-console (operator profile) and the one-shot `topics-init` and `migrate` containers; `deploy/postgres/` (tuned `postgresql.conf`, one role and database per service, dbmate runner) and `deploy/redpanda/topics-init.sh`. Host ports bind to 127.0.0.1, topic auto-creation is off, the cluster uses the builtin `C.UTF-8` locale, and memory sizing comes from new `.env` keys.
- **4.1** (2026-12-23): Added the first service migration: the inventory tables, enum, `CHECK` constraints, partial indexes, `outbox` and `inbox`, and the PL/pgSQL `inventory.reserve_batch` that decides a whole batch for one SKU under its row lock and writes reservations, counters and `reservation.created` outbox rows in one transaction. Functions sit in schema `inventory` with the database `search_path` pinned to `public`; the per-user limit counts the current epoch only.
- **2.11** (2026-12-23): Added `libs/common/tests/test_inbox_property.py` (Property 12: consumer idempotency through the Inbox, against a real Postgres via testcontainers) and the pinned `testcontainers` dev dependency. Tests that need Docker carry the `integration` marker. No changes to `common.inbox` or `common.db` were needed.
- **2.10** (2026-12-23): Added `libs/common/tests/test_consumer_ordering_property.py` (Property 13: per-partition ordering and offset storage in the consumer runner, with brokerless fakes and injected failures). No changes to `common.kafka.consumer` were needed.
- **4.2** (2026-12-23): Added the reservation transition migration: PL/pgSQL attach (conditional, no stock or event), confirm with the transition table and re-reserve (per-user limit applied), release, and the expiry sweep (`SKIP LOCKED` reservations, sorted SKU updates, one version bump per SKU), plus `inventory.write_event` writing `reservation.confirmed|confirm_failed|released|expired` outbox rows with snapshot and `has_order`. Lock order is reservation then SKU everywhere.
- **4.3** (2026-12-23): Added the SKU batcher `inventory.batcher.ReserveBatcher` (per-SKU lanes with one in-flight `reserve_batch` call, batches up to 256, shared futures for duplicate idempotency keys, queue-budget 429, call-timeout 503), the per-instance sold-out flag that refuses requests above the last seen `available`, a short negative cache for unknown SKUs (404), and `InventorySettings` with the new `RESERVE_CALL_TIMEOUT_MS`.
- **5** (2026-12-23): Added the GitHub Actions CI pipeline (lint and type check, unit and property tests, testcontainers integration tests, Buildx builds with a smoke check of all six images, gitleaks over the full history) with SHA-pinned actions and uv 0.8.4, and `.gitleaks.toml` allowing only the published webhook test secret.
- **4.4** (2026-12-23): Added `POST /api/cart/reserve` (Access_Token auth, 422 validation with `RESERVE_MAX_QTY`, optional `Idempotency-Key` with replays and 422 `IDEMPOTENCY_KEY_REUSED`, 404, 409 `SOLD_OUT` / `PURCHASE_LIMIT`, 429 and 503 with `Retry-After`) and the inventory API lifespan that opens the pool, creates the SKU batcher, installs the token verifier and registers the `postgres` readiness check.
- **4.5** (2026-12-23): Added the eval hooks (`POST /api/eval/setup`, `GET /api/eval/stats`, mounted only when `EVAL_ENABLED` is `true`) and `POST /api/auth/demo-login`, making `inventory-api` the dev token issuer. New migration with `inventory.seed_sku` (reservation locks, store and product upsert, SKU lock, `NOWAIT` for late reservations with retries, release, counter reset, epoch and version bump, `store.upserted`, `product.upserted`, `reservation.released` and `stock.adjusted` outbox rows) and a `version` column on `stores` and `products`. Oversell_Count is derived from reservation rows. Demo login is not rate-limited yet.
- **4.6** (2026-12-23): Added the internal attach endpoint `POST /internal/reservations/{reservation_id}/attach`, the first Service_Token-protected route (caller `checkout`, audience `inventory`; verifier installed in the inventory API lifespan). It calls `inventory.attach_reservation` with a hold of `PAYMENT_WINDOW_S + RESERVATION_GRACE_S` and returns the reservation with price, amount and new expiry; repeats for the same order replay, other owners get 404, inactive reservations 409 `RESERVATION_NOT_ACTIVE`.
