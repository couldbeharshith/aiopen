# Blinkut Flash Sale

**Phase 3 · Mumbai OCI and Vercel.** Inventory, checkout, catalog, notifications and mock payments run against PostgreSQL 18 and a single Redpanda broker. See [deployment evidence](README.md) for load measurements. The 3,000 checkout requests/s target remains unproven.

## Ten-minute review

1. Start with the stock lock and allocation loop in [reserve_batch](services/inventory/migrations/20261223000000_create_inventory.sql) and the [SKU batcher](services/inventory/src/inventory/batcher.py).
2. Follow the [checkout endpoint](services/checkout/src/checkout/api/main.py) into the [saga](services/checkout/src/checkout/saga.py) and [payment worker](services/checkout/src/checkout/worker/main.py).
3. Inspect the [mock provider](services/payment_mock/src/payment_mock/api/main.py), [inventory transitions](services/inventory/migrations/20261223000100_reservation_transitions.sql) and [end-to-end assertions](scripts/test_flow.py).

## Running system

```mermaid
flowchart LR
    C[Client or k6] --> G[Caddy]
    G --> I[Inventory API ×3]
    G --> K[Checkout API ×2]
    G --> Catalog
    G --> Notifier
    G --> Grafana
    G --> Ops[Incident copilot]
    Ops --> Prometheus
    Ops --> Loki
    Ops -->|aggregates| Gemini
    I --> Redis
    K --> Redis
    K -->|attach| I
    I --> ID[(Inventory DB)]
    K --> KD[(Checkout DB)]
    IW[Inventory worker ×2] <--> ID
    KW[Checkout worker ×2] <--> KD
    KW -->|create or cancel| P[Payment mock]
    P --> PD[(Payments DB)]
    P -->|signed webhook| K
    IW -->|reservation events| R[Redpanda]
    R -->|reservation events| KW
    KW -->|commands and order events| R
    R -->|commands| IW
    R --> Projector --> ReadDB[(Catalog DB)]
    Catalog --> ReadDB
    R --> Notifier --> Notifications[(Notifier DB)]
```

Each persistent service owns one database and role on the same PostgreSQL instance. Redis holds expiring rate budgets and flash queues. API ports stay inside the Compose network. Granian runs one async Python 3.13 process per replica. Each process owns an asyncpg pool. FastAPI exposes OpenAPI, health and readiness endpoints. Structured logs include correlation IDs. RED metrics use route templates on port 9000.

### HTTP contract

| Request | Behavior |
|---|---|
| POST /api/eval/setup | Enabled by EVAL_ENABLED=true. Seed store_id, product_id, stock and users. Returns users with id and token. GET /api/eval/stats reconciles current-epoch reservations. |
| POST /api/cart/reserve | Bearer token and store_id, product_id, qty. Returns 201 with reservation_id. Optional Idempotency-Key. Sold out returns 409. Queue exhaustion returns 429 with Retry-After. |
| POST /api/checkout | Bearer token, required Idempotency-Key and reservation_id. Returns 201 with id, status, reservation_id and amount_paise. Replays return the current order. |
| GET /api/orders/:id | Only the owner can read the order. A different user gets 404. |
| POST /api/payments/webhook | X-Signature over the timestamp, dot and original body bytes. Returns 204 on acceptance or duplicate. |
| GET /api/stores/:storeId/products | Cached listing with product prices, availability, flash flag and version. Supports If-None-Match. |
| GET /api/notifications | Latest 50 order and hold-expiry events for the authenticated user. |

Inventory issues Ed25519 access tokens through the eval hook or POST /api/auth/demo-login. Checkout uses audience-specific service tokens for internal calls. Private keys are mounted only where needed. The grader's published webhook secret is for the mock environment only.

### Data model and stock invariant

| Owner | Tables and keys |
|---|---|
| Inventory | stores, products, inventory keyed by (store_id, product_id), reservations by UUID with user, quantity, epoch, status, expiry and optional order. |
| Checkout | checkout_keys keyed by (user_id, key) binds a reservation. orders has a deterministic UUIDv5, unique reservation, immutable amount in paise, status, version, deadline, action and run_at. |
| Payments | intents keyed by order_id, unique event_id, amount, status, attempts and next delivery time. |
| Inventory and checkout | Local outbox for committed events and inbox keyed by (consumer, event_id). |

PostgreSQL enforces nonnegative counters and **available + held + confirmed = total**. A reserve transfers available to held. Confirm moves held to confirmed. Release and expiry return held stock to available. The database serializes grants under the SKU row lock across all replicas. Transitions lock reservation rows before sorted SKU rows.

The batcher starts immediately on an idle SKU. While one call runs, concurrent requests accumulate for the next batch of up to 256. One lock acquisition covers the batch. PostgreSQL resolves replays before allocating stock. Keyed requests bypass both 250 ms sold-out shortcuts so a retry of the final grant still succeeds. A 150 ms queue budget bounds waiting. The sweeper takes up to 500 due holds using SKIP LOCKED every 500 ms and drains full batches immediately.

Reseeding advances the epoch and version, releases active reservations and emits new snapshots. The eval stats independently count held and confirmed units from reservation records. Inventory events contain versioned snapshots for a monotonic read projection.

## Gateway and contracts

Caddy binds 127.0.0.1:8088 locally. The production override exposes 80 and 443 with automatic HTTPS for PUBLIC_HOSTNAME and removes database and broker host ports. Set ALLOWED_ORIGINS to the web origin. The gateway overwrites X-Real-IP, filters evaluation routes and never forwards /internal paths.

Generate contracts with `docker compose run --rm --no-deps checks python scripts/export_contracts.py`. GET /docs/{inventory,checkout,payment-mock,catalog,notifier,ops-copilot}.json serves individual OpenAPI files. GET /docs/events.json contains topics, keys and 15 envelope schemas. Payment endpoints under /internal are service-only even though documented.

## Admission and overload

An atomic Redis script uses server time to charge IP and user budgets together. Login has a separate IP limit. Each API also caps concurrent mutations before the first Redis request and the database pool bounds acquisition. Overload returns 429 with Retry-After. Redis failure returns 503 on protected writes. Browsing and payment callbacks are independent.

For flash SKUs, reserve itself joins a Redis sorted set once per user. The oldest eligible tickets can consume the current one-second quota. Others receive X-Queue-Position and Retry-After on the same route. Abandoned tickets expire after 120 seconds. No alternate API or client pass is required. The flash flag is cached from inventory for 60 seconds and refreshed after seed. PostgreSQL remains authoritative for grants.

## Operations

Prometheus discovers every replica through Docker DNS at port 9000 and scrapes every five seconds. The Grafana dashboard at /grafana/d/flash-sale shows rate, errors, p95, admission, stock lock batch sizes, order transitions, catalog delay, consumer lag, outbox and logs. Use the Grafana admin credentials configured on first start. Prometheus and Loki are private.

Docker forwards structured service output to Vector over a loopback-only Fluent input. Vector labels by service in Loki. Filter JSON by correlation_id to inspect an individual request. IDs never become metric labels. The logging buffer is bounded and nonblocking so logs can be lost during a prolonged outage. Metrics count every HTTP request even when successful access logs are sampled. Prometheus and Loki retain up to seven days.

## Local performance comparison

On Dec 23, Docker Desktop hosted k6 and the Phase 1 stack. Each checkout run pre-reserved 400 units, then used 32 VUs against checkout-api directly. Excluding warmup, median p95 over three runs fell from 266.65 to 175.24 ms. Median active duration fell from 1.92 to 1.38 seconds (about 208 to 290 accepted checkouts/s). Durations ranged from 1.54–2.15 s before and 1.23–2.03 s after. All 2,400 orders confirmed with zero oversell. These short runs precede gateway, admission and projection overhead and do not establish sustained capacity.

### Phase 2 gateway measurements · local only

With the dashboard and admission controls enabled, three 32-VU bursts accepted and confirmed 400/400 each. Checkout initiation rates were 229, 173 and 257/s with p95 of 326, 455 and 297 ms. At a fixed 100/s for five seconds, 500/500 confirmed, p95 was 16.1 ms and no iterations dropped. No run here establishes sustained capacity or validates the 3,000/s target. The local load generator shares Docker Desktop with the whole stack.

A separate 500-request hammer against 50 units returned 50 grants and 450 sold-out responses. A reduced festival run (5 stores, 4 products, 100 units) confirmed 100. Both had zero unexpected errors, oversell and counter mismatches. The OCI workload uses different SKUs from the storefront. See [todo.md](todo.md) for commands. k6 reports iterations during the active window, excluding seeding and reconciliation. Checkout mode uses pre-reserved holds. Festival latency covers the final purchase request and reports listing latency separately.

**Observed failure and fix.** One early checkout returned 500 after its transaction committed. asyncpg reused the acquisition timeout while resetting the connection. The pool now gives cleanup five seconds separately and discards timed-out connections without changing the transaction outcome. A later cold run shed two requests before attach. The API pools now open 8 inventory and 12 checkout connections per replica. Longer HTTP keepalive underperformed in three local comparisons and was reverted. Caddy discovers individual API replicas via DNS for round-robin routing.

## Checkout and recovery

```mermaid
sequenceDiagram
    participant U as Client
    participant K as Checkout API
    participant I as Inventory
    participant W as Checkout worker
    participant P as Payment mock
    U->>K: Reservation and idempotency key
    K->>K: Bind user and key to reservation
    K->>I: Attach deterministic order and verify owner
    I-->>K: SKU, price, quantity and expiry
    K->>K: Commit order, create action and order.created
    K-->>U: 201 PENDING_PAYMENT
    W->>P: Create intent keyed by order
    P-->>K: Delayed signed callback
    K->>K: Claim event and commit CONFIRMING with command
    W->>I: Confirm via outbox and Redpanda
    I-->>W: reservation.confirmed via outbox and Redpanda
    W->>W: Commit CONFIRMED with order.confirmed
```

- **Duplicate checkout.** The same user and key with a different reservation returns 422. Different keys for one reservation converge on the same order. Bindings persist for this demo. A crash between attach and order creation leaves a bounded hold. Retrying the same reservation recovers it, otherwise the sweeper releases it.
- **Payment dispatch.** The action lives on the order row. Workers lease up to 64 due rows for three seconds with SKIP LOCKED. They release database locks before HTTP. One batched acknowledgement clears completed actions. Version checks prevent stale responses from overwriting newer actions.
- **Signed callback.** The body contains event_id, order_id, amount_paise and type (payment.succeeded or payment.failed). X-Signature is t=&lt;unix&gt;,v1=&lt;hex HMAC-SHA256(secret, timestamp + "." + raw body)&gt;. The window is 300 seconds. A stable event ID deduplicates retries. The provider schedules delayed callbacks in PostgreSQL and retries failed delivery up to eight attempts.
- **Timeout versus success.** The order lock serializes the webhook and timeout worker. A timely success moves to CONFIRMING. Only a reservation.confirmed event finalizes the order. The normal payment deadline is 600 seconds after attach with 60 seconds of inventory grace. Expiry or failure releases stock and schedules cancel. A late capture is refunded, never reallocated from another buyer. A cancel arriving before create leaves a cancellation row to prevent a later charge.
- **Declines and rejected confirmations.** FAILED or EXPIRED orders issue an idempotent release command. The provider returns REFUNDED for a reversed capture. An already declined intent requires no refund. Repeated cancellation cannot reverse the same payment twice.

## Read side

The catalog projector applies versioned inventory snapshots and product metadata to its own database. Each API caches up to 2,048 serialized listings. PostgreSQL NOTIFY invalidates entries after commit. Generation guards prevent stale refills, striped locks collapse concurrent misses and the one-second TTL bounds missed notifications. The cache avoids a Redis hop. Browsing made no inventory requests and returned HTTP 200 with all three inventory APIs paused.

Run `docker compose exec catalog-projector python -m catalog.replay` to apply retained events to the read database up to initial partition high watermarks. It leaves live group offsets alone. Repair requires retained snapshots for each SKU. A fresh temporary PostgreSQL database rebuilt 23 stock rows from 6,606 events with the same ordered checksum. The notifier uses the event ID as both notification key and deduplication guard.

## Delivery guarantees and limits

State changes and outgoing events commit together. A relay elected by a PostgreSQL advisory lock reads outbox IDs in order, publishes with acknowledgements and deletes acknowledged records. A crash after publish can redeliver. The consumer claims its inbox record inside the same transaction as the business change and stores its offset after commit. The runner processes each partition in order and routes poison messages to the topic's .dlq after retries.

| Topic | Key | Partitions | Retention |
|---|---|---:|---|
| inventory.events.v1 | store_id:product_id | 24 | 30 days |
| inventory.commands.v1 | store_id:product_id | 24 | 7 days |
| inventory.catalog.v1 | store:id or product:id | 6 | compact + 30 days |
| checkout.orders.v1 | order_id | 12 | 30 days |

[Event registry](libs/common/src/common/events.py) defines the envelope and payloads. Redpanda provides independent consumers, keyed ordering and retained events for replay. The single host and broker are failure domains. PostgreSQL hot-row contention, pool saturation and outbox growth are the first things to measure during load testing. The catalog serves its last projected state when inventory slows down.

## Implementation status

| Milestone | Status |
|---|---|
| Foundation | Built. uv workspace, logging, metrics, auth, Kafka helpers, CI, multi-stage Docker images. |
| P1.1 | Built. Seed, reserve, TTL, transitions, replay after sellout, Docker contention tests. |
| P1.2 | Built. Durable mock payments, HMAC verification, cancellation and refunds. |
| P1.3 | Built. Authenticated checkout, order lookup, saga, shared worker lifecycle and local flow tests. |
| Phase 2 | Built locally. Catalog, replay, notifications, admission, gateway, contracts, dashboard and k6. Public gateway measured from a separate Docker host. |
| Phase 3 | Verified in Docker. AI operations, DLQ, chaos, nearby checkout and restock suggestions. Helm rendered. Vercel live against OCI. |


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
- **P1.3** (2026-12-23): Checkout saga, durable compensation, shared worker lifecycle and Docker flow verification.

- **P2.1** (2026-12-23): Bind and read in one statement, insert the winning order and its outbox event in another.

- **P2.2** (2026-12-23): Versioned catalog projection, cached conditional reads, replay and notification consumer.

- **P2.3** (2026-12-23): Shared Redis rate budgets, in-flight caps and FIFO admission on reserve.

- **P2.4** (2026-12-23): Caddy, production TLS override and generated OpenAPI and event schemas.

- **P2.5** (2026-12-23): Grafana provisions Prometheus, Loki and 13 panels. Vector forwards structured logs.

- **P2.6** (2026-12-23): k6 scenarios, reset timeout fix, batched action acknowledgements, verified service token reuse, warm pools and per-replica routing.

## Festival and replenishment

Pipe scripts/festival.sql into docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U inventory. New rows and outbox records commit together. Re-running preserves purchases. Docker verified 500 synthetic Bengaluru locations, 20 items and 50,000 units. BLR-001 lacks F06, BLR-002 holds its five extra units.

The catalog projects versioned locations and confirmed quantities keyed by reservation. Retrying a partially projected event is safe. /nearest ranks in-stock branches by great-circle distance from the selected store (about 500 candidates, no routing service). Exclude unknown coordinates. The client reserves at that store using the normal guarded write. A concurrent buyer can still win. /restock-suggestions subtracts availability from one hour of projected demand using the last 15 minutes of confirmations. This is a short-term heuristic.

## Incident analysis and recovery

POST /api/ops/ask with OPS_API_KEY as a bearer token and a JSON question. The most recent HH:MM is IST. Fixed concurrent queries compare two minutes of checkout status increases with the prior two, plus admission, inventory attach, order transitions and up to 200 matching Loki errors. Only the question and aggregates go to Gemini via AsyncOpenAI. IDs stay in the operator response. Missing credentials or provider failure returns telemetry. One operator call at a time, no model dependency in checkout.

Docker incident drill on Dec 24 at 17:55 IST. Two bursts of 12 unauthenticated requests produced 24 Loki 401s and a Prometheus increase estimate of 25.04 vs 0. Gemini identified unauthorized requests and declined to infer a deeper cause. Prometheus extrapolates between scrapes.

Run scripts/recovery.ps1 locally. SIGKILL of catalog-projector while reseeding a test item left the catalog readable at 1. Restart converged to 2. For a failed consumer, run docker compose run --rm --no-deps checks python scripts/dlq.py inventory.catalog.v1 0 0 with the source topic and DLQ partition and offset. After repair, append --replay. Checked a synthetic product reached catalog with its original ID. Replay appends a record, never rewinds offsets. Schema or key mismatch stops replay.

## Helm alternative

Docker Compose is the VM target. deploy/helm renders nine deployments and six internal services. Use a dedicated namespace with the same database migrations, topics, Redis, Redpanda, Prometheus and Loki provisioned externally. Create one <workload>-env Secret per deployment with the corresponding Compose environment and blinkut-keys with the Compose signing files. Set registry, tag and broker, then install the chart. Point an external gateway at the API services using deploy/caddy/Caddyfile routes. Helm lint and template passed locally. No Kubernetes cluster run.

## Web checkout

The Next.js app in web/app talks directly to Caddy. Catalog reads refresh every three seconds while visible. A guest token lives in memory. A purchase keeps its idempotency key across retries in the open dialog, including a lost checkout response. Reloading the tab discards guest identity. Operator credentials are entered separately and never bundled. Docker Chromium verified BLR-001 direct checkout, fallback to BLR-002, search, categories, operations and switching to BLR-500. Both payments reached CONFIRMED. A fresh Chromium session on Vercel also completed nearby fulfillment against OCI over HTTPS.

## Deployment · Dec 24

The Vercel browser calls harshith-aiopen.duckdns.org over HTTPS. Only Caddy publishes application ports on OCI. Docker forwards TCP 80/443 and UDP 443. Database and broker host bindings are removed by the production overlay. Let’s Encrypt issued the certificate. Operators use separate Grafana and copilot credentials. The evaluation hook and published mock webhook fixture make this a disposable competition environment. Never use real payments or private customer data here.

Ubuntu Compose 2.40.3 raced two exporters writing the same local image tag on the first build. Build one image per Python package, then use up --no-build. The API and its worker use the same image with different commands. External verification uses TEST_GATEWAY and TEST_ORIGIN in scripts/test_flow.py. Four tests require private endpoints or preconnected sockets and run separately inside Compose.

## What failed first under load

On OCI, 128 concurrent k6 users repeatedly listed products, reserved and checked out. The catalog remained responsive. Payment dispatch fell behind and checkout returned 429s on both new purchases and some signed webhook attempts. The provider retried. An operator question for 19:42 IST identified the increased 429s from sampled Loki logs and Prometheus. One upstream Gemini request returned 503, which exercised telemetry fallback. A later request produced the model answer.

Inventory attaches the reservation before the order insert. If checkout sheds the request between these steps, a retry with the same key can finish the order. Without a retry, the reservation can remain unavailable through the 600-second payment window plus 60 seconds of grace. In the burst, 863 attached holds outlived the ordinary 120-second cart TTL. Two concurrent public regression checks also received 429s. All five public cases passed separately from the spike. A next improvement is reserving checkout processing capacity for webhooks and slowing admission when callback lag rises.

A k6 acceptance means HTTP 201, not final payment. The teardown samples stores at different times and stops retrying unsettled holds after a minute. The separate loadtest/reconcile.sh checks ledger quantities against the stock counters, then compares confirmed order and reservation IDs and exact captured amounts. It uses read-only SQL in the database container, with transient comparison files in shared memory. It checks that each confirmed order has a capture. A capture with no matching order cannot be attributed to a specific run from payment records alone.

Final OCI reconciliation after expiry, Dec 24. Burst bench-1798121396237 had 47,017 matched purchases, 2,983 available units, zero held, zero oversold and zero mismatches. All 863 extended holds cleared automatically. Paced bench-1798121805446 had 50,000 matched purchases, zero available, zero held, zero oversold and zero mismatches. Across the entire deployment there were 98,027 confirmed orders, 98,027 captures and no pending callbacks at inspection.

## Python HTTP transport experiment · Dec 24

On the OCI VM, k6 called the gateway over TLS with the public hostname resolved to the Caddy container. Each run prepared authenticated reservations before timing checkout and checked settlement afterward. The generator shared CPU with the system. These short runs measure acceptance, not sustained payment completion.

| Orders / VUs | Original RPS / p95 | aiohttp + grouped callback acknowledgements |
| --- | --- | --- |
| 5,000 / 32 | 273.5 / 282 ms | 514.5 / 106 ms |
| 6,000 / 64 | 291.0 / 691 ms | 573.1 / 185 ms |

All orders confirmed with no oversell or shedding. Over the 6,000-order run including preparation and settlement, sampled container CPU seconds fell from 232 to 163. Mock provider CPU fell from 29 to 8, and checkout workers from 39 to 15. PostgreSQL consumed 48 seconds in the revised run. This is a whole-system comparison with normal background work, not attribution to one change. Callback batches now contain 16 deliveries so a single slow response holds up fewer acknowledgements. A crash before acknowledgement can redeliver a signed event with the same ID.

A separate Docker Desktop client microbenchmark sent 8,000 signed 180-byte posts per round at concurrency 16 to a Go HTTP 204 receiver. One CPU per client, three rounds, median requests/s were HTTPX 779, aiohttp 2,863 and Go net/http 18,090. It excluded JSON parsing, databases and business logic. This first benchmark preceded the Go deployment. The provider accounted for about 5% of revised container CPU, so replacing that client alone cannot close the throughput gap.

## Checkout hot path · Dec 25 IST

Checkout calls the private Go inventory endpoint in [services/attach](services/attach/main.go). It verifies the checkout Ed25519 token, caches only the last verified token through its expiry plus configured skew, and bounds database concurrency to 16. The existing inventory.attach_reservation function still owns the atomic transition and owner check. The Python endpoint remains available for comparison and rollback. Both use the same hold window. Prometheus scrapes the Go request count, overload and server failures, and cumulative duration on port 9000.

The Python checkout worker groups up to 64 intent creations in a single authenticated request. PostgreSQL inserts missing intents together and rechecks amounts on conflicts. Only matching acknowledgements can clear pending work. Signed callbacks and cancellations remain per order. Stateless API pools omit asyncpg's session reset query. This is safe only while handlers avoid session settings, session locks and LISTEN. The follow-up below extends this to stateless workers.

Same VM, same checkout-only k6 scenario as above, 6,000 pre-reserved orders and 64 VUs. Each row includes previous changes.

| Change | Accepted/s | p95 | Container CPU seconds including preparation and drain |
| --- | ---: | ---: | ---: |
| Python payment batches | 627 | 174 ms | 148 |
| Go attachment | 702 | 141 ms | 143 |
| Go attachment repeat | 716 | 135 ms | 144 |
| Stateless Python API pools | 773 | 134 ms | 139 |

Each run confirmed 6,000 with zero errors, shedding or oversell. In the last run, checkout commits dropped to about 39k from 57k for the Go repeat. PostgreSQL used 42.8 CPU seconds, checkout API 21.5 and Go 1.6. Only 947 of the new orders had confirmed at the first sample with all 6,000 accepted. The rest drained asynchronously. At 3,000 completed purchases/s, eight logical CPUs would allow 2.67 ms total CPU per purchase. The sampled PostgreSQL cost alone was about 7.1 ms per purchase across this workload. The next experiment should measure SQL time, WAL and per-order writes before another language port.

A separate two-second test targeting 3,000/s exhausted 128 k6 VUs. k6 reported 4,704 dropped iterations and 1,297 attempted requests. The API shed 64 and accepted 1,233, all of which confirmed. The generator failed its arrival threshold. The first inventory audit after the ordinary TTL found 33 attached holds still pending. An attach can commit before checkout gets a database connection to create the order. A retry uses the same order ID. Without a retry the extended hold must expire. No order was paid twice.

The post-expiry audit found 4,767 available, zero held and 1,233 confirmed. All captured amounts matched. The public 128-VU festival rerun on this build accepted and confirmed 50,000 at 77.0 purchases/s with p95 checkout 1,279 ms and catalog 1,370 ms. This is slower than the earlier 213.32 accepted/s with 2,983 shed. The cause is unresolved. The two WAN runs did not control network conditions or request arrival rate. A checkout-only improvement does not establish an end-to-end throughput improvement.

## Checkout concurrency · Dec 25 IST

On the same OCI VM, Caddy served TLS and k6 shared the host. Each short run timed 6,000 pre-reserved orders at 64 VUs and then waited for settlement.

| Build | Accepted/s | p95 | CPU seconds with setup and drain |
| --- | ---: | ---: | ---: |
| Fresh baseline, two checkout replicas | 829 | 162 ms | 131 |
| Four replicas | 964 | 146 ms | 137 |
| Combined saga queries | 1,036 | 118 ms | 133 |
| Worker pool and projection changes | 1,005 | 165 ms | 127 |

The last configuration traded some burst latency for lower measured CPU. These are single runs. All accepted and confirmed 6,000 with zero oversell or shedding. At 300/s over 40 seconds all 12,000 confirmed after drain, with 62 ms checkout p95. The burst rate measures order creation only. At the first sample with all 6,000 accepted in the last burst, 1,458 were confirmed.

Checkout claims the event and locks the order in one statement. A version-guarded update feeds its primary outbox insert. Failed and expired orders also enqueue release in the same transaction. Catalog writes the sale and versioned stock together. Only the dedicated relay connection holds a session advisory lock. Stateless worker connections skip the extra reset query. Four checkout API processes share the VM with the other services. Checkout workers cap their pools at 12 and the three catalog processes at 10 each to keep headroom below 300 PostgreSQL connections.

A repeat of the final build reached 1,010 accepted/s with p95 126 ms, 129 container CPU seconds and all 6,000 confirmed. A separate colocated festival run used 100 stores, 20 products, five units each and 64 VUs. It accepted 9,996 purchases at 383.3/s, shed four and had no unexpected errors. Checkout p95 was 190 ms and catalog p95 was 30 ms. After settlement, all captures and reservations matched, catalog contained 9,996 sales and four units remained available. This smaller local-network workload cannot establish a speedup over the 500-store WAN test.

## PostgreSQL and payment settlement · Dec 25 IST

After ANALYZE on a quiet database, EXPLAIN showed attachment scanning reservations_due by expiry and filtering by UUID. At the next burst the index was much larger than estimated. Migration 20261225000100 locks the owned row by primary key before evaluating status and expiry. PostgreSQL still enforces the unique order binding and all expiry rules. The API allows up to one second to acquire a connection after attachment to reduce abandoned holds. Normal admission still uses the shorter queue budget.

Same OCI VM, k6 over gateway TLS, 64 VUs and one pre-reserved SKU. Each 6,000-order run confirmed every accepted order with no shedding or oversell.

| Change | Accepted/s | Checkout p95 |
| --- | ---: | ---: |
| Restarted VM, partial index plan | 806 | 127 ms |
| Primary key lookup | 1,142 | 107 ms |
| Payment lookup and longer post-attach wait | 1,157 | 101 ms |
| Grouped inventory and checkout confirmations | 1,107 | 139 ms |

The first two runs read 35,085,229 and zero expiry-index entries respectively. Other runs can still read that index for actual expiration and evaluation tasks. The 1,157/s run is an intermediate build. Short bursts measure admission while settlement continues.

The provider signs one raw JSON body containing up to 32 due captures. Single webhooks still work. Checkout validates the signature, locks orders in ID order, claims payment event IDs, checks amounts and deadlines, and commits status changes and outbox commands together. A batch conflict rolls back and the provider retries individual events. Declines and late captures still take the individual compensation path. Successful batched intent creation leaves a 12-second retry lease. The callback clears it with the status change, saving an indexed update. A missing callback can cause another idempotent provider call.

Consumers can process up to 32 consecutive matching messages on one partition. They advance offsets only after success. An error falls back to single-message retries and dead-letter handling. Inventory runs its existing transition function only on a successful inbox claim. An early experiment returned a PostgreSQL composite type that asyncpg could not decode. Rollback drained the backlog and all 6,000 captures reconciled. The deployed query selects only the scalar outcome.

At 500/s for 30 seconds, the largest sampled CONFIRMING count fell from 5,784 to 205 after grouping inventory, checkout and catalog work. The final run confirmed all 15,000 with 21.5 ms checkout p95. Samples were roughly three seconds apart. PostgreSQL synchronous commit remained enabled. A separate two-second 3,000/s target with 256 VUs failed. k6 reported 4,080 dropped iterations, 1,976 attempts, 37 shed and 1,939 confirmed. Generator and backend shared eight vCPUs.

With the grouped catalog projector, the final 6,000-order burst reached 1,053 accepted/s at 118 ms p95. This ran during a prior test's hold-expiry polling. The 750/s attempts over 30 seconds delivered 745.8/s at 64 VUs and 746.6/s at 128 VUs. All 22,386 and 22,406 attempted checkouts respectively confirmed, with zero API shedding or oversell. Both failed the no-drop threshold. The load generator reported 115 and 95 dropped iterations. These are k6 counters, reported independently of the scripted N cap. All tests use pre-reserved stock and the same VM for generation and serving.

## Dedicated OCI load generator · Dec 25 IST

A second AMD VM with four logical CPUs and 10 GB RAM ran Docker k6 1.3.0 against the public HTTPS endpoint on build 69bb90b. The backend stayed on the original eight-vCPU VM. Setup reserved one SKU before the timed checkout stage.

| Workload | Accepted/s | p95 | Attempted | Confirmed | Shed | k6 dropped |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 VUs, 6,000 burst | 1,215 | 112 ms | 6,000 | 6,000 | 0 | 0 |
| 128 VUs, 750/s for 30 s | 742 | 60 ms | 22,256 | 22,256 | 0 | 244 |
| 256 VUs, 3,000/s for 2 s | 1,024 | 329 ms | 2,359 | 2,239 | 120 | 3,645 |

Both paced tests failed the no-drop threshold. k6 reports dropped iterations separately from the script's capped attempt counter. No unexpected errors or oversell were observed. Moving the generator improved the short burst versus 1,053/s colocated. The high-rate run exhausted its virtual users, so it cannot establish performance at 3,000 delivered requests/s.

## Go checkout admission on OCI

Caddy forwards authenticated POST /api/checkout to checkout-ingress. This Go process uses only the checkout database, the existing Redis admission policy and an authenticated HTTP call to inventory-attach. The image contains both roles. Python still runs the payment and settlement saga. To revert, remove the authenticated checkout matcher and its proxy, then recreate the gateway.

Verified JWTs use a bounded 4096-slot digest cache checked against expiry. Four queues by buyer serialize key binding and four by order group inserts. Each drains up to 64 ready statements without a timer. pgx commits each batch before releasing responses. A failed batch can return 503 to multiple callers. Retry with the original key. Inventory attachment remains parallel because one queue there reduced 48-client throughput from 2,432/s to 2,113/s. An interrupted request after attachment can retry the same deterministic order ID or expire. Orders and outbox rows commit together.

External Docker k6 against public HTTPS from a second VM, MODE=checkout, pre-reserved single SKU. Workers remained active. CPU shares favor PostgreSQL, Redis, gateway and the two Go roles under contention. The original 6,000-order Python run at 64 VUs accepted 1,215/s. Initial Go at the same size accepted 2,148/s. Final observations follow.

| Bench ID | N | VUs | Accepted/s | p95 ms | Confirmed after drain |
|---|---:|---:|---:|---:|---:|
| 1798200936033 | 4500 | 56 | 2672 | 28.6 | 4500 |
| 1798200949413 | 12000 | 64 | 2410 | 40.1 | 12000 |
| 1798200974400 (RATE=3000) | 9000 | 96 | 2551 | 43.6 | 7725 |

The first two runs reconciled every order, capture and reservation with zero oversell. The fixed-rate run failed its thresholds. k6 reported 1,276 dropped iterations and sent 7,725 successful requests. All 1,275 unused holds expired. Audit matched 7,725 captures. A repeat at 128 VUs (1798201066912, N=15000) accepted 12,495 at 2,483/s with 61.8 ms p95 and 2,506 dropped iterations. These short admission measurements exclude reservation setup and settlement drain.

## Checkout and settlement on OCI

The public HTTPS endpoint accepted 96,000 unique orders in 27.84 seconds, averaging 3,448.65/s at 32.77 ms p95. No shedding, drops or unexpected errors. Run bench-1798211760474 started checkout at 15:17:09 UTC on Dec 25. The ledger audit matched all 96,000 orders, captures and reservations after drain. At 15:17:50 only 26,053 orders were CONFIRMED. The audit passed by 15:18:30. This measures durable checkout admission with pre-reserved stock. It excludes reservation setup and is not a claim of 3,449 payments settled each second.

Reproduce on Linux with the production overlay, 8 logical CPUs, 16 GB RAM, POSTGRES_SHARED_BUFFERS=3GB, POSTGRES_EFFECTIVE_CACHE_SIZE=10GB and WORKER_CPUS=6-7. Leave WORKER_CPUS blank on machines with different CPU numbering. The database uses open_datasync with synchronous commits. A separate 2-OCPU VM ran the following from the repository root.

```sh
docker run --rm -v "$PWD/loadtest/sale.ts:/sale.ts:ro" grafana/k6:1.3.0 run -q \
  -e BASE=https://harshith-aiopen.duckdns.org -e MODE=checkout -e N=96000 -e VUS=80 -e RATE=0 /sale.ts
# On the backend, substitute the new run ID and actual accepted count.
sudo docker compose exec -T postgres sh -s -- bench-1798211760474 96000 <loadtest/reconcile.sh
```

The 80-client run used shared iterations. The script packs UUIDs in blocks of 128 to bound k6 setup allocation and slicing. After this run, setup gained keyed retries for 503 responses as well as 429. No checkout retry is hidden in the measurements.

Go ingress groups ready inventory attachments by order, preserving request positions through SQL ordinality. A lost response can retry the same bindings once. Python fallback uses the original single call. The payment mock runs two dispatchers with SKIP LOCKED leases and signed batches up to 64. Settlement inserts outbox rows with one unnest statement. Fresh confirmations for a single SKU lock the reservations in ID order, update counters once and emit one ordered stock snapshot per event. Duplicates and mixed groups roll back the fast path and use the existing transitions. Fetching 500 events used to trigger an immediate partition pause. Buffering four fetches and polling at 30 ms reduced observed inventory drain time for 24,000 checkouts from about 27 to 15 seconds before CPU isolation.

PostgreSQL occupied about 2.5 logical CPUs during admission, with WAL writes on the critical path. Gateway and ingress each used about one. CPU isolation trades slower payment drain for more admission capacity. A local rate limiter and two Go writers regressed throughput. Redis admission and four writers remain enabled.

### Paced checkout test

With WORKER_CPUS=5-7, N=96000, VUS=160 and RATE=3200 the same external test averaged 3,034.88 accepted/s over 30.02 seconds. Run bench-1798212003034 recorded 47.40 ms p95, 91,101 attempted and accepted, no 429 or unexpected HTTP errors, and 4,900 k6 dropped iterations. The scheduled-arrival and attempted-count thresholds failed. The generator hit its VU ceiling at startup. k6 counted one more dropped iteration than the difference between N and attempts. The 4,899 unused reservations were still held at teardown. Settlement continued after admission and all 91,101 orders were confirmed by 15:22:59 UTC.

During a separate test with a single packed string the generator saturated and 19 inventory attachments returned too late. All 59,981 accepted orders settled and 19 orphaned holds expired. The private client now retries an ambiguous batch once with the original identifiers. Setup 429 and 503 responses are retried once with the same reservation key and logged separately.

### Longer run and contention

With the two-thread worker configuration above and N=108000, VUS=80, RATE=0, external k6 sustained 3,414.91 accepted/s over 31.63 seconds at 32.68 ms p95. All attempts succeeded with zero drops. Run bench-1798212189590 began checkout at 15:24:30 UTC. At 15:25:22, 19,005 orders had confirmed and 88,995 were confirming. By 15:26:10 the audit matched 108,000 confirmed orders to 108,000 captured payments and reservations. No held stock, mismatches or oversell remained. Worker bandwidth remains a constraint for longer sales. The checkout rate cannot be extrapolated to indefinite steady-state settlement.

The paced run also reconciled 91,101 orders with 4,899 units returned to stock after expiry. In a separate MODE=hammer run (bench-1798212379351, N=5000, VUS=64), 500 units yielded exactly 500 reservations and 4,500 sold-out responses. Oversell and mismatches were zero.

### Settlement measurement plan

**Open target — 3,000+ fully confirmed orders/s with zero oversell on the existing OCI backend.** The [108,000-order k6 summary](loadtest/results/oci-checkout-108000.json) measures HTTP acceptance. Its final count comes from the inventory check during teardown. The separate ledger audit verifies eventual payment and order outcomes. Neither records the time of each final order commit.

The clearest evidence of the backlog is the snapshot taken 52 seconds after checkout began. Only 19,005 orders were CONFIRMED. The other 88,995 were CONFIRMING, waiting for inventory processing or for checkout to consume its result. The audit timestamp is an upper bound on completion time. It cannot identify the slowest stage.

After review, use the following protocol for baseline and comparison runs.

1. Use the separate k6 VM and a fresh run ID. Record stock, concurrency, arrival rate, worker CPU allocation and application revision. Keep all consumers running.
2. Count each distinct order once when its transition to CONFIRMED commits in checkout. Record per-second completions for the run, checkout-to-confirmation p95, time to last confirmation and the number still pending. Exclude retries and duplicate deliveries.
3. Report a continuous 30-second window under active load alongside the full run including drain. Show accepted and confirmed rates over the same window, dropped arrivals, errors and backlog at both ends. A growing backlog indicates the offered rate exceeds sustainable capacity.
4. Compare payment intent creation, signed callback delivery, checkout outbox age, Kafka partition lag, inventory execution and final checkout writes. Correlate these with CPU contention, PostgreSQL lock waits and WAL sync timing. Start with the deployed worker affinity of CPUs 6–7 and measure the effect of changing it.
5. Reconcile order IDs, reservation ownership, quantities and captured amounts after drain. Check stock conservation per SKU, zero oversell, no duplicate captures and no stranded holds. Run duplicate, decline, timeout and mixed-quantity cases separately.

### Local settlement optimization · Dec 25 (Windows Docker Desktop)

The unchanged reference was c59532bb534c8024596c0525a61bf09464fd4636. A separate
Compose project used fresh test keys and synthetic SKUs, no published ports,
an internal network, PostgreSQL 18.7, synchronous commit and
`track_commit_timestamp=on`. Docker Desktop's Linux VM provided 16 logical CPUs
and 7.95 GB RAM; PostgreSQL shared buffers were 256 MB, Redis 256 MB and
Redpanda 1 GB. The application replica counts were the local Compose defaults,
workers were unpinned, k6 1.3.0 shared the host, and container logging was bounded
JSON rather than the host fluentd listener. Results are local diagnostics, not
a reproduction of OCI's two-VM HTTPS setup.

Counted final checkout commits with `pg_xact_commit_timestamp(orders.xmin)`
for terminal CONFIRMED orders, and reconciled order/reservation IDs, owner,
SKU, quantity, integer captured amount, stock conservation and oversell.
Inventory's k6 teardown count is not the checkout commit count. HTTP p95 is
the final operation; the new optional RUN_ID and scenario timestamps identify
the timed interval. New attempt p95 includes all operations within an
iteration (including catalog and reserve in festival mode), but neither
latency includes asynchronous settlement.

First establish the baseline on unmodified images. Incrementally test one
candidate at a time. Exploratory runs below used fresh synthetic SKUs on the
same isolated database; its size, startup and cache state evolved, so
individual timing differences are diagnostic, not controlled proof of
causation. A final fresh-volume paired comparison follows.

| Variant (12k/80 VUs unless noted) | Accepted/s | HTTP p95 ms | Active confirmed/s | Full incl. drain confirmed/s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline 400/s, 64 VUs, 30s (81 dropped) | 397.23 | 32.37 | 360.50 | 340.65 | 4.98 |
| Baseline burst | 1,838.24 | 100.46 | 799.33 | 1,034.93 | 5.07 |
| Baseline 60k/80 VUs, 40.34s | 1,487.21 | 140.87 | 1,192.59 | 1,319.86 | 5.12 |
| Notifier batch | 1,882.65 | 114.57 | 995.61 | 1,049.90 | 5.06 |
| Notifier + catalog coalescing | 2,257.76 | 68.81 | 412.79 | 1,152.76 | 5.09 |
| Go set-wise attachment experiment | 1,764.45 | 85.47 | 847.23 | 1,018.55 | 4.98 |
| Old Go attachment control | 2,073.61 | 95.59 | 815.10 | 1,109.99 | 5.02 |
| PostgreSQL JSONB wire serialization experiment | 1,803.16 | 90.84 | 726.52 | 987.71 | 5.49 |
| Go set-wise order/outbox insert experiment | 1,681.61 | 131.52 | 681.19 | 987.15 | 5.02 |
| Retained notifier + catalog control | 2,178.65 | 76.10 | 749.09 | 1,128.61 | 5.12 |
| Kafka delivery callback coalescing experiment | 1,366.12 | 104.23 | 678.05 | 862.67 | 5.13 |

Every burst accepted and eventually confirmed all 12,000 requests. The
60,000-order baseline confirmed all 60,000. The paced baseline missed its
arrival threshold; 11,920 unique attempts all confirmed. The 80 unused
reservations later expired, returning all 80 units to available stock.
No burst observed API shedding, unexpected errors, oversell, capture
mismatch or stranded holds. Very short active confirmation rates depend
strongly on the fixed mock callback delay, and should not be compared as
steady state. The Go attachment and order write experiments, JSONB wire
serialization and callback coalescing did not improve the observed workloads
and were reverted, rather than keeping speculative changes.

Retained improvements are deliberately small. Notifier groups already
contiguous, validated events with one durable parameterized INSERT and
preserves first-write-wins on duplicate event IDs. Kafka offsets still
advance after success; failures use the existing single-event retry.
The catalog uses one set-oriented SQL statement for a batch without explicit
flash changes: every confirmed sale is still stored, the latest version of
each SKU is applied once, equal-version ties select the first input, and
current flash state is preserved. Reseed/flash adjustments retain the
original ordered SQL. PostgreSQL notifications for identical store IDs are
coalesced within the existing atomic batch. No API schemas, URLs, authentication,
idempotency, stock lock transitions, payments, outbox guarantees or
durability settings change. Existing Go ingress/attachment code is retained.

In the 12k exploratory runs, notifier transaction commits fell from 11,971
to 2,079 after batching (~83%, while inserts were nearly unchanged). Catalog
row updates dropped from 16,278 to 388 after coalescing (~98%), retaining
approximately 12,000 confirmed sale inserts. These counter deltas include
background work and preparation/drain; collect fresh-volume comparable
measurements before attributing an end-to-end speedup.

#### Final matched comparisons

Each 60,000-order arm used fresh Compose volumes and the same pre-reserved
stock scenario (80 VUs, no fixed arrival rate). Both arms used identical
Docker resources, instrumentation and k6 script. Results:

| Metric | Baseline | Notifier + catalog | Change |
| --- | ---: | ---: | ---: |
| Active duration | 41.71 s | 33.97 s | −18.6% |
| Accepted checkout/s | 1,438.50 | 1,766.37 | +22.8% |
| Checkout p95 | 157.07 ms | 105.20 ms | −33.0% |
| Whole-iteration p95 | 159 ms | 107 ms | −32.7% |
| Final commits inside active window | 54,936 | 51,957 | — |
| Final confirmed/s during active window | 1,317.09 | 1,529.59 | +16.1% |
| Final confirmed/s including drain | 1,279.20 | 1,537.40 | +20.2% |
| Time from last attempt to last confirmed commit | 5.19 s | 5.06 s | −2.6% |
| Notifier database commits | 59,164 | 9,879 | −83.3% |
| Catalog row updates | 80,360 | 2,553 | −96.8% |

Both runs accepted and fully confirmed 60,000 unique orders; no 429, dropped
iterations, unexpected errors, oversell, held stock, ownership/quantity/amount
mismatch or orphan capture. Baseline run bench-1798215988968; candidate
bench-1798216248787. The final active interval exceeds 30 seconds in both
arms. This does not demonstrate the open 3,000 fully confirmed/s target.

Full-path festival workloads fetched the catalog, reserved and checked out
2,000 intended purchases across 20 stores × 20 products × 5 units with
64 VUs. A first baseline attempt aborted **before timed load** on a seed 429.
The script was changed to retry explicit setup 429 once (never an ambiguous
seed write) and both measured arms used that setup. The first matched burst
was inconclusive: baseline 1,964 accepted, 398/s, 36 shed, full iteration p95
333 ms; candidate 1,990 accepted, 308/s, 10 shed, full iteration p95 507 ms.
Both had 0.10% unexpected error samples and failed that threshold; all accepted
orders confirmed with no oversell or orphan capture.

At a moderate fixed 100 attempts/s, both the candidate and the baseline
accepted/confirmed all 2,000, with zero drops, shedding or unexpected errors.
Whole-iteration p95 improved from 55.1 to 25 ms; final operation p95 from
20.03 to 11.16 ms; catalog p95 from 6.75 to 3.89 ms. Confirmations inside
the same active window were 85.30/s vs 85.49/s, and full rates including
mock payment delay were 81.16/s vs 80.28/s. These runs used new SKUs on the
same isolated database and reversed A/B order.

A second saturated festival repeat, in reverse A/B order with per-path
timings, had different results: the candidate accepted all 2,000 at
538.79/s, no shedding or errors; baseline accepted 1,998 at 334.95/s,
one shed and one unexpected sample. Whole-iteration p95 was 569.15 ms
baseline and 215.05 ms candidate. Reserve was the dominant p95
(254.97 vs 143.62 ms); checkout (81.39 vs 70.11 ms) and catalog
(50.99 vs 49.92 ms) were lower. The wide spread between these short burst
repeats prevents a blanket claim about festival saturation capacity. An
additional experimental combined Redis flash-cache/FIFO queue script passed
the ledger audit but achieved 364.23/s with reserve p95 214.76 ms;
it was reverted. Stock and admission policy are unchanged in the final
candidate.

The [local raw evidence](loadtest/results/windows-settlement-20261225.json)
contains k6 summary data, exact confirmed commit bins, observed backlog,
ledger audit and aggregate database and CPU profiling for the intermediate
and final runs. Failed runs are preserved. To reproduce checkout commit
metrics immediately after draining an isolated sale with
`track_commit_timestamp=on`, use the same `RUN_ID`, scenario start and end
from k6; run the new `loadtest/settlement.sh` script inside PostgreSQL:

```sh
# Use a clean, local test-only Compose project. Never use a production hostname.
docker compose run --rm -T k6 run -q -e BASE=http://gateway -e MODE=checkout   -e RUN_ID=bench-1798216248787 -e N=60000 -e VUS=80 -e RATE=0 /tests/sale.ts
# Substitute the actual new run ID/start/end printed in that k6 summary:
docker compose exec -T postgres sh -s -- bench-1798216248787 1798216348.562 1798216382.53   < loadtest/settlement.sh
docker compose exec -T postgres sh -s -- bench-1798216248787 60000 < loadtest/reconcile.sh
```

Use fresh run IDs rather than replaying the example ID. Check that every
terminal row has a recorded commit timestamp; missing or modified row
versions cannot establish exact timing. Record errors, drops, settlement
backlog and CPU/I/O as well as throughput. Short control runs show substantial
timing variance on a shared laptop; repeat and use the existing dedicated
generator on a comparable isolated backend before claiming production speed.

#### Verification

Reproduced the existing CI gates locally in Docker: Ruff and formatting
(78 files), Pyright (0 errors/0 warnings), 14 unit/property tests and two
Testcontainers integration tests passed. Both new tests preserve the actual
batch semantics, including nullable expiry order IDs, duplicate notification
event IDs, stale stock versions, replayed sales, all-null sale arrays on
reservation-only groups and same-version flash adjustments. The Go image,
unchanged from the baseline after rejecting both candidate Go rewrites,
built and ran its unit tests. All six Python image import and console-script
checks passed. The pinned Gitleaks v8.30.1 reported no leaks in 52 Git commits
or the generated patch. No remote CI run was started.

The full local Docker flow passed 10 of 11 tests (including the normal
120-second hold expiry). Correlated logging initially failed because the
measurement-only internal network suppressed the host Vector port.
Pointing the **temporary checkout logging driver** directly at the isolated
Vector address made the exact monitoring test pass; no service code or
production configuration change was necessary. All 11 local cases were
thus verified across the full run and targeted monitoring retry.
Gateway tests exercised the Go admission route: six passed, four private
network-only cases skipped. Supplementary gateway hold-expiry (3-second
test TTL), forced-decline and 3-second payment-window/30-second callback
refund tests each passed. Normal temporary settings were restored.
The new settlement helper independently matched the final 60,000-order
candidate's exact final-commit counts.

#### OCI candidate review

External k6 ran the same 60,000 pre-reserved checkout workload at 80 VUs on the original OCI backend and dedicated generator. Workers stayed on CPUs 6–7. Both versions used synchronous commit, open_datasync, 3 GB shared buffers and PostgreSQL commit timestamp tracking. The review compared sequential runs on the existing database, so cache and data size can affect the results.

| Run | Accepted/s | Checkout p95 ms | Active confirmed/s | Full confirmed/s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline 1798226565287 | 3,315.65 | 33.80 | 603.45 | 1,548.83 | 20.64 |
| Candidate 1798226728531 | 3,364.74 | 33.72 | 521.14 | 1,309.84 | 27.98 |
| Candidate repeat 1798226850277 | 3,452.64 | 32.94 | 457.88 | 1,500.04 | 22.62 |

All three runs accepted all 60,000 attempts with zero drops, shedding, unexpected errors, mismatches or oversell. The ledger audit matched every order to its reservation and captured amount. Both candidate runs projected all 60,000 sales. Five selected public regression tests passed after deployment. The candidate improved checkout acceptance slightly in these runs, while final confirmation throughput stayed below the baseline. The batched services remain deployed following the safety review. The 3,000 fully confirmed orders/s objective remains open. Raw evidence and final commit counts are in [OCI settlement review](loadtest/results/oci-settlement-review.json).
