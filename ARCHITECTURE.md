# Blinkut Flash Sale: Architecture

Living architecture record, updated with every completed task in the same commit. Only what [Implementation status](#implementation-status) lists as built exists; the rest is planned design. Code and migrations are the reference for detail.

## Overview

Blinkut runs 500 dark stores and drops 50,000 units of 20 hot products at 20:00 on festival night. The backend must survive the spike with zero oversell, checkout at 3,000+ requests per second, and app stock that lags the shelves by seconds.

- Python 3.13 monorepo of six services (FastAPI, Pydantic v2, Granian with uvloop, orjson, asyncpg, no ORM), one uv workspace.
- Postgres 18 is the source of truth, one database and role per service. Redis 8 holds cache, rate limits and the waiting room. Redpanda (Kafka API) carries all events, written through a transactional outbox.
- Caddy is the TLS gateway. Everything runs with Docker Compose on one Azure VM (`Standard_D8as_v5`, Ubuntu 24.04) behind a DuckDNS hostname. The Next.js Web_UI is on Vercel.
- Stock decisions are serialized per SKU by a Postgres row lock; each replica batches concurrent reservations for one SKU into one database call.

Fixed hackathon HTTP contract: `GET /api/stores/:storeId/products` (Catalog), `POST /api/cart/reserve` (Inventory), `POST /api/checkout` with `Idempotency-Key` (Checkout), `POST /api/payments/webhook` with `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` (Checkout), `GET /api/orders/:id` (Checkout), `POST /api/eval/setup` plus `GET /api/eval/stats` (Inventory). Webhook secret on the deployment: `whsec_aiopen_r2_test`, the only secret allowed in the repo.

### Consistency model

- **Inventory (strong):** reserve, confirm, release, expire and re-seed take the SKU row lock, so decisions are linearizable per SKU. `CHECK`s enforce `available >= 0` and `available + held + confirmed = total`.
- **Across services (eventual, effectively once):** state change and event commit together via the outbox; delivery is at least once; consumers dedupe with an inbox table or version guards.
- **Read model (monotonic per SKU):** every inventory event carries a full stock snapshot with a version; the catalog projector applies only higher versions. Target staleness under 2 s p95.
- **Saga:** `PENDING_PAYMENT` on order and reservation act as semantic locks; every failure path has a compensation (release, cancel intent, refund).

## Diagrams

Target design; see [Implementation status](#implementation-status) for what exists.

### Containers and calls

```mermaid
flowchart LR
  UI["Web_UI / k6 / operator"] --> GW["gateway (Caddy)"]
  GW --> CAT["catalog-api x2"]
  GW --> INV["inventory-api x3"]
  GW --> CHK["checkout-api x2"]
  GW --> NOT["notifier"]
  GW --> OPS["ops-copilot"]
  CHK -- "attach (Service_Token)" --> INV
  CHK -- "intents, cancel, refunds" --> PAY["payment-mock"]
  PAY -- "signed webhook" --> CHK
  INVW["inventory-worker x2"] --> PGI[("Postgres")]
  INV --> PGI
  INV --> RDS[("Redis")]
  CHKW["checkout-worker x2"] --> PGI
  CAT --> RDS
  INVW <--> RP[("Redpanda")]
  CHKW <--> RP
  RP --> PROJ["catalog-projector"]
  RP --> NOT
  OPS --> RP
```

Only two synchronous calls cross services: checkout to inventory attach, and checkout to payment-mock. Everything else goes through Redpanda. Each service uses its own Postgres database.

### Event flows

```mermaid
flowchart LR
  IO[("inventory outbox")] --> IR["inventory relay"]
  KO[("checkout outbox")] --> KR["checkout relay"]
  IR --> TEV["inventory.events.v1"]
  IR --> TCAT["inventory.catalog.v1"]
  KR --> TCMD["inventory.commands.v1"]
  KR --> TORD["checkout.orders.v1"]
  TCMD --> ICC["inventory command consumer"]
  TEV -- "has_order=1" --> KSC["checkout saga consumer"]
  TEV --> PROJ["catalog-projector"]
  TCAT --> PROJ
  TEV --> NOTI["notifier"]
  TORD --> NOTI
```

Failed messages go to `<topic>.dlq` after retries.

### Checkout saga

```mermaid
sequenceDiagram
  participant C as Client
  participant K as checkout
  participant I as inventory-api
  participant PM as payment-mock
  participant IW as inventory-worker
  C->>K: POST /api/checkout (Idempotency-Key)
  K->>I: attach reservation
  K->>K: tx: order PENDING_PAYMENT + outbox
  K->>PM: create intent
  K-->>C: 201 PENDING_PAYMENT
  PM-->>K: signed webhook payment.succeeded
  K->>K: tx: inbox, decide, outbox confirm command
  K-->>IW: inventory.confirm_reservation (via Redpanda)
  IW->>IW: tx: inbox, confirm, outbox reservation.confirmed
  IW-->>K: reservation.confirmed (via Redpanda)
  K->>K: order CONFIRMED
```

Compensations: `payment.failed` → `FAILED` plus release command; deadline passed → reconcile the intent, else cancel it, order `EXPIRED` plus release; `confirm_failed` after payment → refund, `REFUNDED`; late payment after `EXPIRED`/`FAILED` → confirm with `allow_rereserve`. Checkout's deadline is `attach + PAYMENT_WINDOW_S` (600 s); the reservation expires `RESERVATION_GRACE_S` (60 s) later, so checkout's timeout path normally runs before the sweeper.

### Reservation status (built in SQL)

```mermaid
stateDiagram-v2
  [*] --> HELD: reserve
  HELD --> PENDING_PAYMENT: attach
  HELD --> RELEASED: release
  HELD --> EXPIRED: sweeper
  PENDING_PAYMENT --> CONFIRMED: confirm
  PENDING_PAYMENT --> RELEASED: release
  PENDING_PAYMENT --> EXPIRED: sweeper
  EXPIRED --> CONFIRMED: confirm + allow_rereserve
  RELEASED --> CONFIRMED: confirm + allow_rereserve
```

A stale command never releases confirmed stock. Commands that do not apply are acknowledged without change, or answered with `reservation.confirm_failed`. Order status (`PENDING_PAYMENT` → `CONFIRMED`/`FAILED`/`EXPIRED`/`REFUNDED`, late success from `FAILED`/`EXPIRED`) is planned with Checkout.

## Gateway routing (planned)

| Path | Upstream |
|---|---|
| `/api/stores/*/restock-suggestions`, `/api/notifications` | `notifier` |
| `/api/stores/*` | `catalog-api` |
| `/api/cart/*`, `/api/eval/*`, `/api/auth/*`, `/api/waiting-room/*` | `inventory-api` |
| `/api/checkout`, `/api/payments/webhook`, `/api/orders/*` | `checkout-api` |
| `/api/ops/*`, `/mcp` | `ops-copilot` |
| `/grafana/*` | `grafana` (basic auth if `OPS_DASHBOARD_PASSWORD`) |
| `/internal/*`; `/api/eval/*` unless `EVAL_ENABLED == "true"` | 404 |

## Services

Each service is a uv package under `services/<name>/` (`src/` layout, `api` subpackage, optional worker). APIs listen on 8000 and expose `/metrics` on 9000. No service reads another's database.

| Service | Processes | Owns | Status |
|---|---|---|---|
| Inventory | `inventory-api` x3, `inventory-worker` x2 (relay, sweeper, command consumer, admission ticker) | Stock and reservations (source of truth), reserve, eval hooks, demo login, internal attach, waiting room; produces `inventory.events.v1`, `inventory.catalog.v1`; consumes `inventory.commands.v1` | API, SQL, worker (relay, sweeper, command consumer) built; waiting room, Fulfilment_Router planned |
| Checkout | `checkout-api` x2, `checkout-worker` x2 | Orders, idempotency store, webhook, saga (`decide`), commands and order events | planned |
| Catalog | `catalog-api` x2, `catalog-projector` | CQRS read model, listing (L1 + Redis + ETag), SSE, replay | planned |
| Payment_Mock | `payment-mock` | Intents, cancel, refunds, delayed signed webhooks with fault injection | planned |
| Notifier | `notifier` | Notifications, Restock_Advisor | planned |
| Ops_Copilot | `ops-copilot` | `/api/ops/ask`, DLQ admin API, MCP server | planned |

### Inventory (built parts)

- **Schema** (`services/inventory/migrations/`): `stores`, `products`, `inventory` (counters, `epoch`, `version`, `is_flash`, `per_user_limit`, `fillfactor 50`), `reservations` (enum status, partial indexes for sweeper, idempotency and per-user limit), `store_neighbors` (empty), `outbox`, `inbox`. Tables live in `public`, functions in schema `inventory`; the database `search_path` is pinned to `public` and each function sets its own.
- **`inventory.reserve_batch`**: one round trip per SKU batch: lock SKU, replay by `(user, store, product, idempotency_key)`, per-user limit (current epoch), greedy allocation in arrival order, one version bump, `reservation.created` outbox row per grant. Outcomes `GRANTED`, `REPLAY`, `SOLD_OUT`, `LIMIT`; no rows for an unknown SKU.
- **Transitions** (`20261223000100`): `attach_reservation` (no stock change, no event), `confirm_reservation` (with re-reserve and per-user limit), `release_reservation`, `expire_due` (`SKIP LOCKED`), event helper `inventory.write_event`. Each locks the reservation before the SKU and writes its event with the snapshot. Repeated commands change nothing more. Commands for a reservation attached to another order are refused (`order_mismatch` / ignored).
- **`inventory.seed_sku`** (`20261223000200`): releases active holds (`reservation.released`, reason `reseed`), resets counters, bumps `epoch` and `version`, writes `store.upserted`, `product.upserted`, `stock.adjusted`. Late reservations are locked `NOWAIT` and the call retried (up to 5, then 503 `SEED_BUSY`) to avoid deadlock.
- **`ReserveBatcher`** (`inventory.batcher`): one lane per SKU, one in-flight call per SKU per process, batches up to `RESERVE_BATCH_MAX_SIZE` (256), shared futures for duplicate keys, queue deadline `QUEUE_BUDGET_MS` → 429, call timeout `RESERVE_CALL_TIMEOUT_MS` → 503, sold-out flag (250 ms, refuses requests above the last seen `available`), negative cache for unknown SKUs (404). Runs in autocommit.
- **`POST /api/cart/reserve`**: Access_Token auth; 201 `{reservation_id, store_id, product_id, qty, expires_at}`; replay with `Idempotent-Replayed: true`; 422 validation and `IDEMPOTENCY_KEY_REUSED`; 404; 409 `SOLD_OUT` / `PURCHASE_LIMIT`; 429 / 503 with `Retry-After`. Idempotency scope is user + store + product + key. Not wired yet: Admission_Pass, rate limits, `allow_nearest`.
- **Eval and login**: `POST /api/eval/setup` and `GET /api/eval/stats` (mounted only when `EVAL_ENABLED` is exactly `true`), `POST /api/auth/demo-login` (not rate-limited yet). Oversell_Count is computed from current-epoch reservation rows, not counters. Users are token subjects only (UUIDv7, no user table).
- **Attach** `POST /internal/reservations/{id}/attach`: Service_Token from `checkout` (audience `inventory`), body `{order_id, user_id}`, returns reservation, price, amount and new expiry (`PAYMENT_WINDOW_S + RESERVATION_GRACE_S`); idempotent for the same order; 404 for another user; 409 `RESERVATION_NOT_ACTIVE`.
- **Command consumer** (`inventory.worker.commands.InventoryCommandHandler`, task 4.7): subscribes to `inventory.confirm_reservation` and `inventory.release_reservation` (group `inventory-commands`). One transaction: `Inbox.claim` (a duplicate returns at once), then the SQL transition, whose outbox event commits with it. The command's event id becomes the event's causation id; correlation id and `traceparent` carry over. Errors propagate to `ConsumerRunner` (retry, then DLQ). `inventory-worker` runs it.
- **API runtime**: lifespan builds `InventoryRuntime` (settings, `Database`, batcher, identity key) on `app.state`, installs Access_Token and Service_Token verifiers and the `postgres` readiness check. Importing the app needs no keys or database.

### Payment mock (built)

One row per order in payments.intents fixes the amount, outcome and webhook ID at creation. A due-time index and a renewable retry deadline allow delayed signed delivery after restart. The authenticated cancel endpoint refunds captured intents or records cancellation before a late create can charge. A decline is configurable via DECLINE_RATE.

### Planned services

Checkout: idempotency keys with request hash, `order_id = uuid5(ORDER_NAMESPACE, reservation_id)`, HMAC webhook verification (300 s window), pure `decide` saga core shared by webhook, consumer and action runner, attach (800 ms timeout, circuit breaker) and intent calls (300 ms). Catalog: L1 → Redis → database listing with single flight and weak ETag, projector with version guards, SSE, replay into shadow tables. Notifier: notifications and an EWMA-based Restock_Advisor. Ops_Copilot: deterministic incident analyzer, then an OpenAI-compatible LLM, with DLQ admin API and MCP.

## Cross-cutting concerns

### Authentication and keys

`scripts/gen_keys.py` writes to `secrets/` (gitignored; re-runs keep keys, `--rotate` replaces): `identity.pem` (Ed25519, `inventory-api` only), `service-<name>.pem` per service, `admission-pass.key` (HMAC secret) and `jwks.json`. Services read `SECRETS_DIR` (`/run/secrets` in containers). Compose declares every file as a secret; no container mounts one yet.

`common.auth` (built):
- **Access_Token:** EdDSA JWT, `iss` `blinkut-identity`, `aud` `blinkut-api`, `sub`, `name`, 24 h. Verifier checks algorithm, claims and lifetime with a 30 s leeway and keeps an LRU of verified claims. `inventory-api` issues (eval setup, demo login) and verifies them.
- **Service_Token:** EdDSA, `iss` = `kid` = calling service, `aud` = target, 300 s, reused 240 s per audience. Verifier rejects disallowed callers before any crypto. Only `inventory` verifies them so far; nothing signs them yet.
- `install_auth`, `require_user` / `CurrentUser`, `require_service(...)`: 401 problem details with `WWW-Authenticate`.
- Planned: Admission_Pass (`base64url(user|sku|exp).hmac`, 120 s, no I/O), webhook signature, operator key `OPS_API_KEY`. Wrong owner returns 404.

### Event delivery

- Handlers never publish to Kafka; they insert into `outbox` in the state-change transaction. Ruff TID251 bans `common.kafka.producer` and `confluent_kafka` in `api` packages.
- `OutboxRelay` (built, running in inventory-worker): advisory-lock leader per service, reads and deletes on the lock connection, batches of 1,000, idempotent producer (`acks=all`, lz4), delete only after ack, retry from the first failure.
- `ConsumerRunner` (built, running in inventory-worker): one poll loop, per-partition ordered workers, header pre-filter, offsets stored after the handler's commit, transient errors pause and retry, handler errors retry 5 times (50 ms doubling, cap 1.6 s) then go to `<topic>.dlq` with `x-*` headers, invalid events go to the DLQ at once, backpressure, context restored from headers.
- `common.events`: `Envelope[T]` (`id` UUIDv7, `type`, `source`, `time`, `correlation_id`, `causation_id`, `aggregate_id`, `aggregate_version`, `schema_version`, `data`), `EVENT_REGISTRY` for all 15 event types (topic, partition key, model), `TOPICS`, `order_id_for`. Kafka headers: `event_type`, `event_id`, `correlation_id`, `traceparent`, `schema_version`, `has_order` (inventory only). Inventory events carry a `stock` snapshot.
- Outbox and inbox DDL are `common.outbox.OUTBOX_DDL` and `common.inbox.INBOX_DDL`; every service migration uses them verbatim. `Inbox.claim` returns `False` for an already processed `(consumer, event_id)`.

| Topic | Partitions | Key | Retention | Producer |
|---|---|---|---|---|
| `inventory.events.v1` | 24 | `store_id:product_id` | 30 d | inventory |
| `inventory.catalog.v1` | 6 | `store:<id>` / `product:<id>` | compact + 30 d | inventory |
| `inventory.commands.v1` | 24 | `store_id:product_id` | 7 d | checkout |
| `checkout.orders.v1` | 12 | `order_id` | 30 d | checkout |
| `<topic>.dlq` | 3 | original key | 30 d | consumers |

`topics-init` creates these (replication 1, auto-creation off, never changes partition counts); keep it in sync with `common.events.TOPICS`.

### Spike protection

- Built: `common.db` acquire bounded by `QUEUE_BUDGET_MS` (429 `OVERLOADED`, 503 `DATABASE_UNAVAILABLE` on connection loss) and the batcher's queue budget.
- Planned: GCRA rate limits in Redis, per-replica concurrency limit (`MAX_IN_FLIGHT`), circuit breaker on checkout → inventory, waiting room (`ADMISSION_RATE`), `RateLimit` headers.

### Errors, logs, metrics, health

- RFC 9457 problem details `{type, title, status, detail, code, correlation_id}`, `type` = `urn:blinkut:problem:<code-kebab>`; validation errors add `errors`. Raise `ProblemError`. Unhandled exceptions become 500 `INTERNAL` inside `CorrelationMiddleware`. Middleware is pure ASGI.
- Logs: structlog JSON lines with `timestamp`, `level`, `service`, `event`, `correlation_id`, `trace_id`, `span_id`. Inbound `X-Correlation-ID` is validated; `traceparent` is parsed or created (flags `00`). One `http.request` access log per request (2xx, 409, 429 sampled by `ACCESS_LOG_SAMPLE`).
- Metrics on port 9000 per process, started in the app lifespan: `http_requests_total`, `http_request_duration_seconds` (route templates), `outbox_backlog`, `outbox_publish_latency_seconds`, `consumer_events_total`, `consumer_handle_seconds`, `consumer_lag`. Other business metrics, OpenTelemetry tracing, Alloy, Loki, Tempo and Grafana are planned.
- `/healthz` is event-loop only; `/readyz` runs named checks with a 1 s timeout (503 `NOT_READY`). `inventory-api` registers `postgres`.

### Configuration

pydantic-settings; settings subclass `common.settings.ServiceSettings` (shared `.env`, unknown keys ignored). `.env.example` lists every key by section; `.env` and `secrets/` are gitignored. Key defaults: `EVAL_ENABLED` `true` in `.env.example` (off if unset), `RESERVATION_TTL_S` 120, `PAYMENT_WINDOW_S` 600, `RESERVATION_GRACE_S` 60, `RESERVE_MAX_QTY` 10, `RESERVE_BATCH_MAX_SIZE` 256, `SOLD_OUT_FLAG_TTL_MS` 250, `RESERVE_CALL_TIMEOUT_MS` 2000, `QUEUE_BUDGET_MS` 150, `MAX_IN_FLIGHT` 512, `WEBHOOK_SECRET` `whsec_aiopen_r2_test`.

### Images and local infrastructure

- `docker/python.Dockerfile`: one multi-stage image per service (`--build-arg SERVICE=<uv package>`, optional `APP`), uv 0.8.4 builder with non-editable install, `python:3.13-slim-bookworm` runtime as UID 10001, `CMD run-service`; workers override the command. Keys are never baked in.
- `docker-compose.yml` (project `blinkut`): `postgres:18.7`, `redis:8.12.2-alpine` (AOF, `volatile-lru`), single `redpanda` broker, `redpanda-console` (profile `operator`), one-shot `topics-init` and `migrate` (dbmate, one run per database as its owning role). Host ports bind to 127.0.0.1. Memory sizing comes from `.env`. Postgres uses `C.UTF-8`, tuned `postgresql.conf`, one role and database per service created by `deploy/postgres/init/`. `inventory-api` (x3) and `inventory-worker` (x2, `deploy.replicas`, no host ports, only the secrets each needs) wait for `migrate` and `topics-init` to complete and for Postgres and Redpanda to be healthy. The checks profile runs Docker-based verification.
- `common.server.serve` runs Granian with one worker process; `common.app.create_app` wires logging, metrics, correlation, problem handlers, health and the lifespan.

### CI

`.github/workflows/ci.yml` (push, PRs to `main`, manual): `lint` (`uv sync --locked`, ruff, format check, pyright), `test` (non-integration and integration, Hypothesis `ci` profile), `images` (six service builds with smoke check, no push), `gitleaks` (checksum-pinned 8.30.1, `.gitleaks.toml` allows only the webhook test secret). Actions pinned to SHAs, uv to 0.8.4.

## Shared library `common` (`libs/common`)

Built: `server`, `app`, `metrics`, `health`, `settings`, `logging`, `context`, `problems`, `correlation`, `auth`, `events`, `db`, `outbox`, `inbox`, `kafka.producer`, `kafka.settings`, `kafka.consumer`, `relay`. Planned: `limits` and resilience (GCRA, concurrency limiter, circuit breaker, retry), `dlq`, webhook helpers, tracing setup. Runtime dependencies are pinned exactly in `libs/common/pyproject.toml`.

## Repository layout

Built: `libs/common`, `services/<name>` (inventory has API, SQL and command handler; payment-mock has durable intents and callbacks, remaining APIs are health-only skeletons; worker entrypoints exit "not implemented"), `scripts/gen_keys.py`, `docker/python.Dockerfile`, `docker-compose.yml`, `deploy/postgres/`, `deploy/redpanda/topics-init.sh`, `.github/workflows/ci.yml`, `.gitleaks.toml`, `.env.example`, `conftest.py` (Hypothesis profiles `dev` 100, `ci` 300), `AGENTS.md`, this file. Planned: production and chaos Compose overrides, `deploy/` (caddy, grafana, host, helm), `loadtest/`, `chaos/`, `docs/`, `web/`, `scripts/export_contracts.py` and `smoke.py`, `README.md`.

## Key decisions

- Python 3.13, FastAPI, Granian, orjson, asyncpg, no ORM; one process per container, scaled by Compose replicas.
- Postgres per-service databases on one server; row locks give per-SKU linearizability. Cost: shared failure point on the VM.
- Per-SKU micro-batching plus one PL/pgSQL call per batch removes row-lock convoys on a hot SKU. Cost: stock logic lives partly in SQL.
- Sold-out flag with 250 ms TTL answers 409 without I/O and remembers the last `available`, so smaller requests still reach the database. A stale flag causes a brief false 409, never an oversell.
- Redpanda single broker with confluent-kafka; custom polling outbox relay with advisory-lock leadership (no Debezium, no `LISTEN/NOTIFY`). Cost: up to 20 ms idle latency, replication 1.
- Our own `AIOProducer` wrapper, because the library's async producer rejects headers.
- The consumer poll loop is the only caller of the consumer; workers only record offsets. Retry delays 50, 100, 200, 400, 800 ms; `x-attempts` counts handler calls.
- Ed25519 JWTs, one key per service, selected by `kid`; verifiers cannot mint tokens.
- Service identities use uv package names (`payment-mock`, `ops-copilot`); import names use underscores. Shared library is `common`.
- `uvloop` has marker `sys_platform != 'win32'`; OTLP over HTTP, not gRPC.
- Problem `type` values are URNs. Unhandled errors become problem details inside the correlation middleware so the request context is intact.
- Metrics server starts in the app lifespan (Granian serves from a child process). Typed routes use FastAPI's serializer, untyped routes `OrjsonResponse`; routers come from `create_router`.
- `json`/`jsonb` use binary orjson codecs; `bytes` parameters count as already-encoded JSON.
- Database errors are `ProblemError` subclasses (`DatabaseOverloaded`, `DatabaseUnavailable`) so handlers need no handling code and workers treat them as transient.
- Compose publishes ports on 127.0.0.1 only (Docker bypasses ufw); `C.UTF-8` locale keeps SQL and Python sort order equal; topic auto-creation off; AOF `everysec` Redis.
- Reserve idempotency: same key with another `qty` → 422 `IDEMPOTENCY_KEY_REUSED`; refusals store nothing; replay returns current state. Numeric `store_id` / `product_id` are coerced to strings, `qty` must be an integer. `RESERVE_MAX_QTY` is checked in the handler.
- A queued reserve request leaves at its deadline, but a sent one waits (bounded by `RESERVE_CALL_TIMEOUT_MS`) so a grant is never lost silently.
- Per-user limit counts only the current `epoch`; re-reserve also applies it. A batch without grants writes nothing.
- Eval setup emits `reservation.released` (reason `reseed`) per released hold and uses `NOWAIT` plus retry to avoid deadlock. `EVAL_ENABLED` is read at import and only `true` mounts the router.
- Attach returns price and amount so checkout needs no catalog lookup; `PENDING_PAYMENT` is idempotent only while unexpired.
- The command handler treats `IGNORED`, `ALREADY_CONFIRMED`, `NOT_FOUND` and `CONFIRM_FAILED` as normal outcomes (the SQL already wrote any event), so only infrastructure errors retry. (Task 4.7)
- CI uses the gitleaks CLI tarball (checksum pinned), pinned action SHAs and uv 0.8.4, and always the Hypothesis `ci` profile.

Known limits at 10x: hot-row commit latency on one SKU (next: stock buckets), single Postgres and broker, one relay leader per service, Python CPU on the reserve path.

## Implementation status

| Task | Status | What exists |
|---|---|---|
| 1.1-1.3 | built | Git repo, ignore rules, `AGENTS.md`; uv workspace, six service skeletons, tool config; `.env.example`, `scripts/gen_keys.py` |
| 2.1-2.3, 2.5, 2.7-2.9 | built | `common` settings, logging, context, problems, correlation, app factory, metrics, health, server, auth, events, db, outbox, inbox, Kafka producer, relay, consumer runner |
| 2.4, 2.6, 2.10, 2.11 | built | Property tests 11 (auth), 15 (events), 13 (consumer ordering), 12 (inbox, testcontainers) |
| 3.1, 3.2 | built | Compose infrastructure, Postgres init and migrate, topics-init; shared Dockerfile |
| 4.1-4.3 | built | Inventory migrations (schema, `reserve_batch`, transitions), `ReserveBatcher` |
| 4.4-4.6 | built | Reserve endpoint and API runtime; eval hooks, demo login, `seed_sku`; internal attach |
| 5 | built | CI pipeline and `.gitleaks.toml` (not yet run on GitHub) |
| 4.7 | built | `inventory.worker.commands.InventoryCommandHandler` (inbox claim, confirm or release, outbox in one transaction) |
| 4.8 | built | `inventory.worker.sweeper.ExpirySweeper`: `expire_due(500)` every 500 ms, drains at once on a full batch, survives DB errors; run by `inventory-worker`; no tests |
| 4.9 | built | `inventory.worker.main:run`: relay, sweeper and command consumer as asyncio tasks, SIGTERM drains, any task ending exits 1 (Compose restarts); metrics on 9000; Compose services `inventory-api` x3, `inventory-worker` x2 |
| P1.1 | built | Last-unit replay and single-SKU contention tests |
| P1.2 | built | Payment mock and raw-body signature validation |
| Day 2 | planned | Checkout, Catalog, Notifier, local gateway |
| Day 3 | planned | Spike protection, observability, contract docs, k6, production Compose, TLS gateway, first deployment |
| Day 4 | planned | Ops_Copilot, DLQ tooling, seeding, Fulfilment_Router, Restock_Advisor, chaos, Helm, Web_UI, full deployment, README |
| Day 5 | planned | Grader dry run, final polish |

The Compose checks profile exercises real services on the private network. Keyed reserve calls bypass both sold-out checks so PostgreSQL can replay the last grant.

## Change log

- **1.1** (2026-12-22): Git repo, ignore rules, `AGENTS.md`, this file.
- **1.2** (2026-12-22): uv workspace, six service skeletons, pinned dependencies, TID251 outbox rule.
- **1.3** (2026-12-22): `.env.example`, `gen_keys.py`; `WEBHOOK_` prefix for Payment_Mock settings.
- **2.1** (2026-12-22): Settings, JSON logging, request context, problem details, correlation middleware.
- **2.2** (2026-12-22): App factory, RED metrics, health endpoints, Granian runner.
- **2.3** (2026-12-22): `common.auth`: Access_Tokens, Service_Tokens, dependencies.
- **2.4** (2026-12-22): Property 11 test (auth).
- **2.5** (2026-12-22): `common.events`: envelope, 15 payload models, registry, topics.
- **2.6** (2026-12-22): Property 15 test (envelope round trip).
- **2.7** (2026-12-22): `common.db`, `OutboxWriter`, `Inbox`.
- **3.2** (2026-12-22): Shared multi-stage Dockerfile and `.dockerignore`.
- **2.8** (2026-12-22): Kafka producer wrapper, `KafkaSettings`, outbox relay.
- **2.9** (2026-12-22): Consumer runner with retries, DLQ, ordered partition workers.
- **3.1** (2026-12-22): Compose infrastructure, Postgres roles and tuning, topics-init, migrate.
- **4.1** (2026-12-23): Inventory schema and `reserve_batch`.
- **2.11** (2026-12-23): Property 12 test (inbox idempotency, testcontainers).
- **2.10** (2026-12-23): Property 13 test (consumer ordering).
- **4.2** (2026-12-23): Reservation transitions and `write_event` in SQL.
- **4.3** (2026-12-23): `ReserveBatcher`, sold-out flag, `InventorySettings`.
- **5** (2026-12-23): CI pipeline and gitleaks config.
- **4.4** (2026-12-23): `POST /api/cart/reserve` and inventory API lifespan.
- **4.5** (2026-12-23): Eval hooks, demo login, `inventory.seed_sku`.
- **4.6** (2026-12-23): Internal attach endpoint, first Service_Token route.
- **ARCHITECTURE.md** (2026-12-23): Condensed to a short overview, diagrams, status and change log.
- **4.7** (2026-12-23): Inventory command handler: inbox claim, confirm or release, outbox event in one transaction.

- **4.8** (2026-12-23): Expiry sweeper loop over `inventory.expire_due`.
- **4.9** (2026-12-23): Inventory worker process and Compose services with replicas.
- **P1.1** (2026-12-23): Shared inventory build, Docker checks and keyed replay after sellout.
- **P1.2** (2026-12-23): Durable payment intents, delayed HMAC callbacks and idempotent cancellation.
