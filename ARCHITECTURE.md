# Blinkut Flash Sale

**One stock row decides the last unit.** A sale changes inventory and the order in a single durable PostgreSQL transaction after a signed payment callback. The catalog, notifications and analytics consume versioned events independently. [Performance evidence](#production-purchase-results) counts distinct confirmed orders, including the time to finish delayed callbacks.

## Ten-minute review

1. Start with [the per-SKU queue](services/attach/reserve.go), [group allocation](services/inventory/migrations/20261227160900_stock_held.sql) and [ordered fallback](services/inventory/migrations/20261223000000_create_inventory.sql).
2. Follow [checkout](services/attach/checkout.go) into [place_order](services/checkout/migrations/20261227161100_place_order.sql) and [the payment worker](services/checkout/src/checkout/worker/main.py).
3. Trace [delayed delivery](services/payment_mock/src/payment_mock/api/main.py) into [signature verification](services/checkout/src/checkout/api/main.py), [payment deduplication](services/checkout/migrations/20261227161200_capture_payments.sql) and [stock confirmation](services/inventory/migrations/20261227161000_atomic_capture.sql).
4. Check the [rollback assertions](scripts/check_capture.sql), [compensation](services/checkout/src/checkout/saga.py), [HTTP tests](scripts/test_flow.py) and [independent ledger audit](loadtest/reconcile.sh).

## Running system

```mermaid
flowchart LR
    C[Client or k6] --> G[Caddy]
    G --> Rsv[Go reserve]
    Rsv -->|tracing or validation fallback| I[Inventory API]
    G -->|seed and login| I
    G --> Ch[Go checkout]
    G -->|orders and webhook| K[Checkout API]
    G --> Catalog
    G --> Notifier
    G --> Grafana
    G --> Ops[Incident copilot]
    Ops --> Prometheus
    Ops --> Loki
    Ops -->|aggregates| Gemini
    Rsv --> Redis
    Ch --> Redis
    I --> Redis
    K --> Redis
    Rsv --> ID[(Inventory tables)]
    I --> ID
    Ch --> KD[(Checkout schema)]
    K --> KD
    subgraph PG[One PostgreSQL database, separate roles]
        KD -->|attach and capture functions| ID
    end
    IW[Inventory workers] <--> ID
    KW[Checkout workers] <--> KD
    KW -->|create or cancel| P[Payment mock]
    P --> PD[(Payments DB)]
    P -->|signed webhook| K
    IW -->|stock events| R[Redpanda]
    R -->|expiry and release| KW
    KW -->|compensation commands and outcomes| R
    R -->|commands| IW
    R --> Projector --> ReadDB[(Catalog DB)]
    Catalog --> ReadDB
    R --> Notifier --> Notifications[(Notifier DB)]
```

Go serves the two busiest POST routes. Python 3.13 and FastAPI implement the other APIs, fallbacks and workers. Containers own independent pools, credentials, readiness checks and route-level RED metrics. Redis stores expiring budgets and waiting-room tickets. Only Caddy exposes API traffic to the internet.

**Consistency boundary.** Inventory and checkout share one database, each with its own role, tables, migrations and outbox. Checkout can execute two inventory functions with fixed search paths. It cannot write inventory tables directly. Co-location saves durable commits and removes the gap between attachment and order creation. It couples these two services to the same primary and requires coordinated migrations. Payments, catalog and notifications have separate databases. No network request runs under a stock lock.

### HTTP contract

| Request | Behavior |
|---|---|
| POST /api/eval/setup | Enabled by EVAL_ENABLED=true. Seed store_id, product_id, stock and users. Returns users with id and token. GET /api/eval/stats reconciles current-epoch reservations. |
| POST /api/cart/reserve | Bearer token and store_id, product_id, qty. Returns 201 with reservation_id. Optional Idempotency-Key. Sold out returns 409. Queue exhaustion returns 429 with Retry-After. |
| POST /api/checkout | Bearer token, required Idempotency-Key and reservation_id. Returns 201 with id, status, reservation_id and amount_paise. Replays return the current order. |
| GET /api/orders/:id | Only the owner can read the order. A different user gets 404. |
| POST /api/payments/webhook | X-Signature over the timestamp, dot and original body bytes. Returns 204 for accepted events and single-event duplicates. A conflicting batch returns 409 for individual retry. |
| GET /api/stores/:storeId/products | Cached listing with product prices, availability, flash flag and version. Supports If-None-Match. |
| GET /api/notifications | Latest 50 order and hold-expiry events for the authenticated user. |

Inventory issues Ed25519 access tokens through the eval hook or POST /api/auth/demo-login. Checkout uses audience-specific service tokens for internal calls. Private keys are mounted only where needed. The grader's published webhook secret is for the mock environment only.

### Data model and stock invariant

| Owner | Tables and keys |
|---|---|
| Inventory | stores, products, inventory keyed by (store_id, product_id), reservations by UUID with user, quantity, epoch, status, expiry and optional order. |
| Checkout | checkout_keys keyed by (user_id, key) binds a reservation. orders has a deterministic [UUIDv8 or legacy UUIDv5](#wal-bytes-per-order), unique reservation, immutable amount in paise, status, version, deadline, action and run_at. |
| Payments | intents keyed by order_id, unique event_id, amount, status, attempts and next delivery time. |
| Inventory and checkout | Local outbox for committed events and inbox keyed by (consumer, event_id). |

PostgreSQL enforces nonnegative counters and **available + held + confirmed = total**. A reserve transfers available to held. Confirm moves held to confirmed. Release and expiry return held stock to available. The database serializes grants under the SKU row lock across all replicas. Transitions lock reservation rows before sorted SKU rows.

The Go queue collects up to 256 requests per SKU. Small groups wait at most five milliseconds to fill before dispatch. Later arrivals accumulate during SQL execution. Queue waits are bounded at 1,500 ms in Go and 150 ms in Python. An expired queued request receives 429. The database resolves successful keyed retries even after sellout. The sweeper takes up to 500 due holds using SKIP LOCKED every 500 ms and drains full batches immediately.

Reseeding advances the epoch and version, releases active reservations and emits new snapshots. The eval stats independently count held and confirmed units from reservation records. Inventory events contain versioned snapshots for a monotonic read projection.

## Gateway and contracts

Caddy binds 127.0.0.1:8088 locally. The production override exposes 80 and 443 with automatic HTTPS for PUBLIC_HOSTNAME and removes database and broker host ports. Set ALLOWED_ORIGINS to the web origin. The gateway overwrites X-Real-IP, filters evaluation routes and never forwards /internal paths.

Generate contracts with `docker compose run --rm --no-deps checks python scripts/export_contracts.py`. GET /docs/{inventory,checkout,payment-mock,catalog,notifier,ops-copilot}.json serves individual OpenAPI files. GET /docs/events.json contains topics, keys and 17 envelope schemas. Payment endpoints under /internal are service-only even though documented.

## Admission and overload

An atomic Redis script uses server time to charge IP and user budgets together. Login has a separate IP limit. Each API also caps concurrent mutations before the first Redis request and the database pool bounds acquisition. Overload returns 429 with Retry-After. Redis failure returns 503 on protected writes. Browsing and payment callbacks are independent.

For flash SKUs, reserve itself joins a Redis sorted set once per user. The oldest eligible tickets can consume the current one-second quota. Others receive X-Queue-Position and Retry-After on the same route. Abandoned tickets expire after 120 seconds. No alternate API or client pass is required. The flash flag is cached from inventory for 60 seconds and refreshed after seed. Go collapses simultaneous cache misses per SKU. Go evaluates both request budgets and the flash queue in one Redis call. A missing flag costs no ticket or budget. The Python tracing and validation fallback uses the same keys. A 120-buyer regression checks both directions of the handoff. Under the default 50/s quota the first 50 get holds, the next 70 keep their ranks, and position 51 starts a second retry interval. PostgreSQL remains authoritative for grants.

## Operations

The gateway redirects /grafana/ to a Grafana externally shared dashboard when GRAFANA_PUBLIC_ID is set. On a new installation copy the default dashboard, retain only the twelve Prometheus charts, disable annotations, enable external sharing with time selection and set the public link’s final segment in the gateway environment. Recreate the gateway after changes. Refresh the copy when panels change. Private logs, administration and the copilot remain authenticated.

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
    participant K as Checkout
    participant D as PostgreSQL
    participant W as Worker
    participant P as Payment mock
    U->>K: Reservation and idempotency key
    K->>D: Bind key, lock and extend owned hold, insert order with create action
    D-->>K: Commit
    K-->>U: 201 with order ID and status
    W->>D: Lease due actions
    W->>P: Create intents keyed by order ID
    P-->>K: Delayed signed webhook
    alt Valid capture before deadline
        K->>D: Claim event, confirm stock and orders, append stock.sold
    else Decline, timeout or unavailable hold
        K->>D: Record failure, queue release and cancellation
        W->>P: Cancel or refund
    end
    U->>K: GET order status
```

- **Duplicate checkout.** The same user and key with a different reservation returns 422. Different keys for one hold converge on its deterministic order ID. Four Go writers route a given user to the same lane. PostgreSQL unique keys and the reservation lock arbitrate across replicas. A batch returns only after commit.
- **Durable dispatch.** The order carries its create or cancel action. Workers lease up to 64 due actions for twelve seconds on create and three on cancel using `SKIP LOCKED`. HTTP runs after commit. An accepted intent is keyed by order ID. A lost acknowledgement or worker restart can safely repeat the call. A matching callback clears the lease. The provider persists its delayed callback alongside the outcome.
- **Signed callbacks.** Each event carries `event_id`, `order_id`, `amount_paise` and `type`. `X-Signature` covers the Unix timestamp, a dot and the unmodified body bytes using HMAC-SHA256. The verifier enforces a 300-second window. The public single-event form and internal arrays of up to 64 events use the same signature. A 409 rolls back the entire array before individual retries. A transport timeout retains the durable retry schedule.
- **Timeout race.** The order lock serializes expiry and payment. The reservation lock protects attachment and confirmation. Wall-clock expiry is checked after acquiring locks, including time spent waiting for a hot SKU. A valid capture transfers held units into confirmed units and sets the order to `CONFIRMED`. Failure and expiry issue a release command and schedule cancellation. Late captures are refunded. A cancel that beats create leaves a tombstone. The default payment window is 600 seconds with 60 seconds of additional inventory grace.
- **Grouped events.** A multi-buyer grant on an unlimited SKU emits `stock.held` with the final snapshot and quantity. Keyed, limited, traced and partially satisfiable batches retain ordered per-request decisions. Confirmation emits one `stock.sold` per SKU with each sale’s quantity, amount, buyer, order, reservation, correlation ID and payment event ID. This one committed event feeds both projections. Pending orders use their durable action and need no additional `order.created` publication. Historical order schemas remain decodable.

## Upgrading the original checkout database

Fresh volumes initialize the schema automatically. For an existing installation, keep the source and target on the same PostgreSQL 18 primary. Allow space for a second copy, index builds and WAL. Use the production Compose flags for every command on the VM.

1. Keep the old stack serving. Run `docker compose exec -T postgres bash -s -- prepare < scripts/colocate.sh`. This tracks source mutations by primary key and grants the checkout role a schema in the inventory database.
2. Apply the checkout migrations in that schema. Deploy compatible projectors and notification consumers before enabling grouped events. Run the script with `sync` instead of `prepare`. Binary COPY and count verification run online. Completed tables can be skipped on retry.
3. Pause new writes. Let old payment actions, callbacks and outboxes drain. Stop the old checkout writers. Run `finish`. A write fence protects the source while the final delta is applied and verified. Before activation, `abort` can reopen the source. After activation the legacy database stays fenced. Switching back would require migrating subsequent writes.
4. Apply the inventory migrations, start the new roles and verify an older paid order by retrying its key. Run `docker compose exec -T postgres psql -U postgres -d inventory < scripts/check_capture.sql`. Use `CHECKOUT_DATABASE=checkout` inside the audit container only for historical runs. COPY changed the new rows’ commit timestamps.

## Read side

The projector accepts up to 96 records in partition order for one subscription. A mix of holds and payments now shares one SQL statement. It keeps the latest stock version per SKU and inserts **all** sales, even from older snapshots. Explicit flash changes use ordered writes. Failed batches fall back to ordered single events. Offsets advance after the transaction succeeds or a dead letter is stored.

The catalog projector applies versioned inventory snapshots and product metadata to its own database. Each API caches up to 2,048 serialized listings. PostgreSQL NOTIFY invalidates entries after commit. Generation guards prevent stale refills, striped locks collapse concurrent misses and the one-second TTL bounds missed notifications. The cache avoids a Redis hop. Browsing made no inventory requests and returned HTTP 200 with all three inventory APIs paused.

Run `docker compose exec catalog-projector python -m catalog.replay` to apply retained events to the read database up to initial partition high watermarks. It leaves live group offsets alone. Repair requires retained snapshots for each SKU. A fresh temporary PostgreSQL database rebuilt 23 stock rows from 6,606 events with the same ordered checksum. The notifier uses the order ID for grouped confirmations and the event ID for individual events. The sales projection deduplicates by reservation ID.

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

## Production purchase results

Dec 27, OCI Mumbai. [Machine-readable runs](loadtest/results/oci-paid.json) include k6 output, PostgreSQL commit counts for each UTC second, the final ledger and unsuccessful experiments. The checkout and inventory upgrade went live at 13:10 UTC. A replay of a paid order across the switch returned the same ID and amount. The original database remains fenced. The production path uses no test routing header.

**What one purchase measures.** A second OCI VM runs Docker k6 over public HTTPS. A buyer reserves one unit with a bearer token, then checks out using the reservation ID as the idempotency key. The mock captures payment and sends a signed success after a random 0.5–5 s delay. We use 1,000 buyers, one store, one ordinary product and zero random declines for throughput. The final stock count comes from PostgreSQL. A different test exercises flash admission and its queue. Forced declines, timeouts and late-capture refunds use separate runs.

**Denominators.** HTTP/s counts both public POSTs. Accepted/s counts successful checkout responses. Active confirmed/s counts distinct confirmed order rows whose final commits landed during the k6 window. Full confirmed/s divides all confirmed orders by elapsed time from the scheduled sale start through the later of the last response and last confirmation commit. It includes payment drain. Each order stops changing on confirmation. Both VM clocks run NTP. Per-second rates vary. The p95 is the combined HTTP time before payment completes.

| Configuration | Purchases planned | Accepted/s | Confirmed/s active | Confirmed/s full | HTTP pair p95 | k6 drops | 429 | k6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 144 clients, shared iterations | 216,000 | 3,489 | 3,322 | 3,203 | 65 ms | 0 | 0 | Pass |
| 3,400/s, 384 clients | 204,000 | 3,209 | 3,057 | 2,971 | 64 ms | 10,961 | 16 | Fail |
| 3,400/s, earlier writeback | 204,000 | 3,359 | 3,198 | 3,100 | 65 ms | 2,379 | 0 | Fail |
| 3,400/s, preconnect during vacuum | 204,000 | 2,764 | 2,421 | 2,548 | 259 ms | 38,013 | 0 | Fail |
| 3,400/s, reduced maintenance budget | 204,000 | 3,396 | 3,118 | 3,133 | 74 ms | 170 | 0 | Fail |
| 3,400/s, 512 clients after idle | 204,000 | 3,177 | 2,987 | 2,903 | 209 ms | 13,158 | 0 | Fail |
| 3,200/s, 512 clients, 120 s | 384,000 | 3,199 | 3,110 | 3,070 | 62 ms | 0 | 0 | Pass |
| 3,350/s, 512 clients, 90 s | 301,500 | 3,349 | 3,221 | 3,172 | 64 ms | 0 | 0 | Pass |
| 3,600/s, 512 clients, 90 s | 324,000 | 3,557 | 2,507 | 2,806 | 148 ms | 3,629 | 0 | Fail |
| 3,350/s, integrated gate, 90 s | 301,500 | 3,349 | 3,244 | 3,174 | 56 ms | 0 | 0 | Pass |
| 3,250/s, integrated gate, 180 s | 585,000 | 3,249 | 3,126 | 3,160 | 64 ms | 153 | 0 | Fail |
| ecaaabe, 3,350/s, 90 s | 301,500 | 2,709 | 2,603 | 2,565 | 394 ms | 57,643 | 0 | Fail |
| ecaaabe, same settings, repeat | 301,500 | 3,345 | 2,716 | 2,983 | 77 ms | 388 | 0 | Fail |
| ecaaabe, 3,200/s, 120 s | 384,000 | 3,190 | 3,098 | 3,062 | 75 ms | 1,129 | 0 | Fail |

At **3,350 scheduled purchases/s for 90 s** all 301,500 orders settled at 3,171.75/s including the final 5.03 s of callbacks. All 30 complete, UTC-second-aligned 60-second windows within traffic ranged from 3,212 to 3,353 confirmations/s. The separate two-minute run placed 384,000 purchases, including 373,301 confirmations during traffic. Its 60 complete moving minutes ranged from 2,991 to 3,201/s. Both passed k6 strict mode with zero unexpected errors and oversell.

The updated Go admission path repeated the 90 s trial with 301,500 confirmations, zero drops, zero errors and zero oversell. It sustained **3,173.51 confirmed/s including 4.99 s drain**, 6,699 HTTP/s and 56 ms combined request p95. All 30 full moving minutes during traffic ranged from 3,238 to 3,353 confirmations/s.

In the three-minute extension k6 issued 584,848 of 585,000 planned purchases. Its scheduler reported 153 dropped iterations, so **strict mode failed**. Every issued order confirmed, with zero HTTP errors, rejections or oversell. The ledger measured 3159.77 confirmations/s including 5.07 s drain. Across 120 complete moving minutes the rate ranged from 3037 to 3255 confirmations/s.

Offering 3,600/s during maintenance overran this setup. k6 reported 3,629 dropped starts and the last payment took 24.10 s after traffic ended. All 320,372 issued purchases reconciled. The full rate fell to 2,806/s.

For these paced runs, use `-e VUS=512 -e PRECONNECT=1`. Use `-e RATE=3350 -e N=301500` for 90 seconds or `-e RATE=3200 -e N=384000` for two minutes. The nine-second connection stage makes one ordinary catalog GET per client, with zero reservations. It precedes the scheduled clock. For the closed-loop run below, k6 starts cold and each of 144 clients waits for a response before buying again.

**Independent checks.** The audit refuses missing timestamps, a wrong confirmation count, remaining holds, missing amounts, captures without delivery or a missing payment inbox claim. The expanded pass also matches projected quantities, stock versions and intended recipients. The first four historical production trials used the original payment amount and recipient checks. A new single-pass timestamp query reproduced the complete 216,000-order report byte for byte.

**Last unit and expiry.** For `bench-1798377889913`, 64 clients sent 5,000 reserve attempts against 500 units in 0.886 s. Exactly 500 received a hold, 4,500 received 409, and none were shed. Reserve p95 was 17.46 ms. After expiry the public stats endpoint returned 500 available, zero held, zero confirmed and zero oversell.

### Cache and error response review

On ecaaabe the first 90 s test issued 243,858 purchases. Disk utilization peaked at 99.7% and PostgreSQL wrote 169,487 full-page images. The identical repeat confirmed 301,114 orders at 2,983/s including drain, with 388 dropped starts and 77 ms HTTP pair p95. Both reconciled with zero oversell. The variation prevents attributing a checkout throughput improvement to the patch. The 120 s run at 3,200/s confirmed 382,872 at 3,062/s through drain, with 1,129 dropped starts. It failed strict mode. All 60 full one-minute windows within traffic measured 3,075 to 3,200 confirmations/s. No reservations were left held.

On the application VM the median cached listing call fell from 2.58 to 1.30 µs over seven sets of 50,000 calls per image. The cache still coalesced 80 misses and refused a stale refill during invalidation. On public HTTPS the new quantity appeared after 106 ms and the ETag changed. Three Go microbenchmark samples per variant gave median flash key construction of 100 vs 55 ns and error encoding of 1,304 vs 313 ns. Error allocations dropped from 15 to 2. These are isolated costs. A separate 5,000-request sellout test granted 500 holds and returned 4,500 conflicts at 5,081 requests/s with zero oversell. All 500 units returned after TTL.

### 500-store festival

The flash test seeds 500 stores × 20 products × five units. Each of 96 clients reads a store listing, reserves one unit and checks out over HTTPS. No purchase is pre-reserved. This exercises the per-SKU waiting room and 10,000 stock rows. It has a different bottleneck from the single-row batching test above.

| Projector and reservation path | HTTP/s | Confirmed/s full | Confirmed | 429 | Catalog events within 2 s | Strict |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Same-type batches, Python flash | 2,303 | 713 | 50,000 | 0 | 33,683 / 130,000 | Pass |
| Mixed batches, Python flash | 2,039 | 637 | 49,986 | 14 | 129,926 / 129,972 | Fail |
| Mixed batches, Go flash | 3,950 | 1,170 | 50,000 | 0 | 130,000 / 130,000 | Pass |

The Go run completed 150,000 public calls in 37.976 seconds. The p95 for listing, reserve and checkout together was 117 ms. Including 4.75 s of payment drain, the full purchase rate rose 64% over the first run. All 130,000 projection observations were within 500 ms.

The histogram measures time from event creation through the projection commit. Counts include setup and are global to this deployment, sampled from 40 s before purchases (or six seconds before generator launch for Go) to 60 s after the last confirmation. All three runs balanced inventory, payments, sales and recipients with zero oversell. The second shed 14 reservations and therefore failed strict mode.

Reproduce with `-e MODE=festival -e STRICT=1 -e STORES=500 -e PRODUCTS=20 -e N=50000 -e VUS=96` instead of the smoke parameters below. Run both SQL checks for the resulting run ID.

**Crash and dead-letter drill.** On an isolated Docker network, SIGKILL interrupted the projector after its SQL commit and before its offset acknowledgement. The group resumed at offset 3 and reached 5. Replaying a stale dead letter twice advanced it to 7. The recovered catalog, a clean replay of all seven events and the mixed-batch consumer agreed on version 7, zero available, four unique paid reservations and seven sold units. All three sorted reservation ID checksums matched.

### Reproduce the purchase measurement

On the application VM use the production and socket overlays. Use `POSTGRES_SHARED_BUFFERS=3GB`, `POSTGRES_EFFECTIVE_CACHE_SIZE=10GB` and `POSTGRES_MIN_WAL_SIZE=8GB` for the 16 GB OCI VM. Leave fsync, synchronous_commit and track_commit_timestamp on. The separate load generator uses a unique run ID and the deployment's public host. For a small rerun use `N=3200 RATE=0 VUS=32`. The fixed-rate duration is N divided by RATE.

```sh
RUN_ID=bench-$(date +%s%3N)
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q \
  -e BASE=https://harshith-aiopen.duckdns.org -e RUN_ID="$RUN_ID" \
  -e MODE=smoke -e STRICT=1 -e N=216000 -e VUS=144 -e RATE=0 /tests/sale.ts
```

Copy the run ID and k6 fields `start_epoch_s`, `end_epoch_s` and `accepted` into the variables below on the application host. Check the k6 exit code first. A run with a single dropped iteration fails, even when every issued purchase eventually settles. k6 reports scheduled drops independently of the script's N cap. Seed requests, optional connection checks, stats and SQL verification sit outside the sale window.

```sh
docker compose exec -T postgres sh -s -- "$RUN_ID" "$START" "$END" "$ACCEPTED" < loadtest/settlement.sh
docker compose exec -T -e CHECK_PROJECTIONS=1 postgres sh -s -- "$RUN_ID" "$ACCEPTED" < loadtest/reconcile.sh
```

### Sharing an OCI disk

The database, Redpanda, Redis and monitoring share a 100 GB boot volume. During a reservation vacuum the disk read and wrote about 59 MB/s combined. We measured 259 ms p95 and missed starts. Autovacuum stays enabled. The updated PostgreSQL configuration limits maintenance concurrency and gives vacuum and analyze a smaller I/O budget. This delays cleanup, so watch dead tuples, autovacuum progress and free space in longer tests.

On the dedicated OCI host we also tried earlier background writes. The following Linux kernel settings affect the entire host until reboot. They apply to the tuned rows only. The original 144-client result used the host defaults.

```sh
sudo sysctl -w vm.dirty_background_bytes=16777216 vm.dirty_bytes=100663296 \
  vm.dirty_writeback_centisecs=100 vm.dirty_expire_centisecs=500
```

On this host the original values were `vm.dirty_ratio=20`, `vm.dirty_background_ratio=10`, `vm.dirty_writeback_centisecs=500` and `vm.dirty_expire_centisecs=3000`. Setting the ratios restores percentage thresholds. Across trials cache state, checkpoints, maintenance and table size varied. The results describe each full configuration. They cannot isolate the effect of a single setting.

## Full purchase rehearsal

Dec 27, OCI Mumbai. A separate VM ran Docker k6 over HTTPS through the public Caddy instance. A temporary routing header selected an isolated Docker stack on the same application VM. The normal deployment remained available. These numbers describe that rehearsal. [All eleven runs, including failures](loadtest/results/oci-rehearsal.json) include per-second commits and WAL deltas.

| Experiment | Purchases offered | Accepted/s | Confirmed/s during arrivals | Confirmed/s through drain | k6 |
| --- | ---: | ---: | ---: | ---: | --- |
| Co-located, two workers | 60,000 | 2,131 | 1,907 | 1,808 | Pass |
| Grouped stock events | 60,000 | 3,039 | 2,375 | 2,426 | Pass |
| Durable order actions alone for payment creation | 60,000 | 3,457 | 2,305 | 2,684 | Pass |
| Larger WAL allowance | 216,000 | 3,372 | 3,226 | 3,128 | Failed, eight shed |
| Two checkout writers | 216,000 | 3,182 | 1,681 | 2,435 | Pass |
| Four payment dispatchers | 216,000 | 2,616 | 2,511 | 2,467 | Failed |
| Four writers, two dispatchers, bounded retries | 216,000 | 3,390 | 3,223 | 3,141 | Pass |

The final test sent two requests for each purchase on one standard SKU at 144 concurrent clients. It had 65 ms p95 for the two HTTP calls together, 5.05 seconds of final payment drain and zero oversells. We disabled random declines for throughput and exercised forced decline and delayed capture separately. The flash queue has a separate admission limit. WAL fell from about 10.4 KB per paid order in the two-worker control to 5.7 KB in the final run, including background activity. Checkpoints, table size and cache warmth varied. Comparisons measure the whole configuration.

At 10× load, the hot row still serializes stock mutations. Each incoming request also consumes TLS, Redis and application CPU. Watch oldest queued hold, WAL stalls and unpaid backlog first. Scale gateways independently, split independent SKUs across primaries and retain a single authority for the contested SKU. A broker outage leaves a durable outbox backlog. Projections can lag until it drains. All components currently share one failure domain.


## Change log

The dated sections below record earlier designs and benchmark conditions. Use the opening review for the current request path.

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

POST /api/ops/ask with a guest bearer token and a JSON question. Operations obtains the same guest token as checkout automatically. Each copilot instance accepts one analysis at a time with at least five seconds between starts. The most recent HH:MM is IST. Fixed concurrent queries compare two minutes of checkout status increases with the prior two, plus admission, order transitions, route and component rates, p95 for reserve, checkout and callbacks, and up to 200 matching Loki errors. Error codes come from an allowlist and never include request bodies. Only the question and aggregates go to Gemini via AsyncOpenAI. Correlation IDs stay in private logs and are omitted from the report. Missing credentials or provider failure returns telemetry. The application computes the numeric summary directly. A live check found that the model extrapolated an already aggregated error count. The model now adds qualitative advice only. Responses containing digits are discarded. The model call has a wall-clock timeout. Checkout runs independently. A Dec 27 exercise used six invalid bearer tokens. The Go gateway counted six 401s, Loki showed six UNAUTHENTICATED samples and three matching correlation IDs. The model correctly reported no increase when the previous window had the same count.

Docker incident drill on Dec 24 at 17:55 IST. Two bursts of 12 unauthenticated requests produced 24 Loki 401s and a Prometheus increase estimate of 25.04 vs 0. Gemini identified unauthorized requests and declined to infer a deeper cause. Prometheus extrapolates between scrapes.

Run scripts/recovery.ps1 locally. SIGKILL of catalog-projector while reseeding a test item left the catalog readable at 1. Restart converged to 2. For a failed consumer, run docker compose run --rm --no-deps checks python scripts/dlq.py inventory.catalog.v1 0 0 with the source topic and DLQ partition and offset. After repair, append --replay. Checked a synthetic product reached catalog with its original ID. Replay appends a record, never rewinds offsets. Schema or key mismatch stops replay.

## Helm alternative

Docker Compose is the VM target. deploy/helm renders eleven deployments and eight internal services. Use a dedicated namespace with the same database migrations, topics, Redis, Redpanda, Prometheus and Loki provisioned externally. Create one <workload>-env Secret per deployment with the corresponding Compose environment and blinkut-keys with the Compose signing files. Set registry, tag and broker, then install the chart. Point an external gateway at the API services using deploy/caddy/Caddyfile routes. Helm lint and template passed in Docker. No Kubernetes cluster run.

## Web checkout

The sticky API strip displays the configured origin on both views. Copy gives the base URL, the address opens the inventory OpenAPI spec, and Backend info links to the k6 comparison. The benchmark figure is a historical single-SKU result.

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

## Round 2: isolated OCI checkout throughput

**Retain the lighter HTTP health probes.** They remove repeated Python interpreter startup across replicas without skipping dependency checks or changing probe schedules. With 60,000 pre-reserved checkouts at 80 concurrent clients, the first original-to-probes pair was 2,756 → 2,796 accepted/s (+1.5%), 496 → 609 confirmed/s during arrivals, and 1,023 → 1,350 settled/s including drain (+32.0%); checkout p95 53.8 → 53.6 ms. With fresh volumes the replicate was 2,721 → 2,761 accepted/s (+1.5%), 414 → 604 confirmed/s during arrivals, and 1,008 → 1,270 settled/s including drain (+26.0%); checkout p95 59.5 → 53.6 ms. The four runs admitted and reconciled every order, with zero oversell.

**Separate 160-client burst:** 3,096 → 3,033 accepted/s (-2.0%), 312 → 495 confirmed/s during arrivals, and 1,019 → 1,167 settled/s including drain (+14.5%); checkout p95 101.3 → 103.2 ms using the same shared-fixture generator. All admitted orders reconciled against reservations and captured amounts. The retained configuration exceeds 3,000 accepted/s on this short 160-client test but not on the 80-client test; its admission speed is slightly below the original at 160 clients. The highest rate in this table is an isolated burst result, not an increase over the earlier public deployment's acceptance record and not proof of 3,000 confirmed orders/s. During the one-minute, 1,000/s shared-generator trial on the retained probes, 978/s were admitted, 929/s confirmed during load, 1298 arrivals were never issued and the remaining confirmations took 5.1 s to complete.

**CPU placement trades ingress for settlement.** On this host CPU IDs 6 and 7 are SMT siblings; 4 and 6 are from different physical cores. With the four saga services on the latter pair, the initial/replicate settlement rates were 1,513/1,524/s, with 2,468/2,480/s admitted. Only an **opt-in** production-overlay setting, `SETTLEMENT_CPUS`, is provided. An unset value continues to inherit `WORKER_CPUS`; projector/notifier placement and CPU shares are unchanged. Do not copy CPU IDs to a host with a different physical topology.

**Not shipped:** set-wise inventory/outbox writes, a set-wise idempotency bind, a typed Go JSON envelope and a two-thread Go cap failed to beat the probe-only arm. The Go cap also produced 17 failed HTTP attempts. The generated-deadline/index experiment enabled PostgreSQL HOT updates and passed the disposable migration/rollback check, but a clean comparison did not establish an incremental gain worth rewriting the orders table and coordinating a worker rollout. Keep the current schema, sync durability, delayed signed payments and full replay logic. On the clean control, sampled admission CPU averaged 1.34 logical cores for PostgreSQL, 0.90 for the existing Go checkout ingress and 0.77 for the gateway. A language change alone would not remove those durable writes or the deferred payment/stock work. No Rust, Cython or extra Go service was substituted without evidence.

### Measurement

The API ran on the 4-OCPU/16-GB OCI server and k6 on a **different** OCI VM. The benchmark used private HTTP through the isolated Caddy gateway, not the public deployment or a direct database shortcut. The existing live stack remained running but was not a test target. The benchmark stack had an unchanged 5-logical-CPU aggregate quota, 7 GiB memory cap and 256 MiB of PostgreSQL shared buffers. Unless explicitly named, saga workers were pinned to logical CPUs 6–7 (two threads of one physical core). Do not compare the absolute numbers directly to the earlier public-host capacity record.

Each 60,000-order checkout run authenticated buyers and pre-reserved actual stock for one SKU via the API before starting its timed checkout scenario. This is **not** a catalog+reserve+checkout rate. Each run used a new SKU namespace. The comparison kept signing, idempotency, reservation TTL, synchronous commits, fsync, transactional outboxes and delayed mock webhooks intact. Deterministic throughput runs set mock decline probability to zero; that is not a claim about a mixed success/failure workload. No timing was inferred from HTTP 201 alone.

**Accepted/s** = successful 201 checkouts divided by the active load interval. **Confirmed/s during load** counts the same run's final database commits inside that interval. **Settled/s incl. drain** divides all confirmed orders by the interval from scenario start to the last confirmed commit (not instantaneous or indefinite capacity). **Dropped** means k6 never issued the iteration, not that the API rejected it. All settled runs include a stock/ledger comparison and exact final-commit timestamps. [Sanitized evidence, including commit bins and resource profiles](loadtest/results/oci-round2-20261225.json).

| Run | Intended workload | Accepted / attempted | Accepted/s | HTTP p95 ms | Confirmed/s during load | Settled/s incl. drain | Drain s | Unexpected / dropped |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| a1 | original initial control | 60,000/60,000 | 2,755.7 | 53.8 | 496.4 | 1,022.7 | 36.9 | 0/0 |
| b1 | spread + high-share saga experiment | 60,000/60,000 | 1,481.3 | 108.3 | 1,353.8 | 1,315.0 | 5.1 | 0/0 |
| h1 | lighter probes, original CPU placement | 60,000/60,000 | 2,796.0 | 53.6 | 608.6 | 1,350.3 | 23.0 | 0/0 |
| m1 | lighter probes, saga on two physical cores | 60,000/60,000 | 2,467.8 | 61.5 | 1,051.0 | 1,513.2 | 15.3 | 0/0 |
| s1 | lighter probes + set-wise inventory SQL | 60,000/60,000 | 2,663.0 | 58.0 | 686.7 | 1,216.7 | 26.8 | 0/0 |
| sb1 | s1 + set-wise idempotency bind | 60,000/60,000 | 2,539.8 | 60.1 | 735.4 | 1,172.3 | 27.6 | 0/0 |
| g1 | lighter probes + 2 Go threads per edge service | 59,983/60,000 | 2,242.5 | 61.3 | 796.3 | 1,239.9 | 21.6 | 17/0 |
| t1 | lighter probes + typed Go outbox JSON | 60,000/60,000 | 2,568.9 | 59.4 | 709.0 | 1,217.9 | 25.9 | 0/0 |
| aa1 | clean baseline saturation | 60,000/60,000 | 2,721.1 | 59.5 | 413.6 | 1,007.6 | 37.5 | 0/0 |
| ap1 | clean baseline paced 1,000/s | 58,598/58,598 | 976.4 | 46.9 | 836.4 | 898.4 | 5.2 | 0/1402 |
| ax1 | clean baseline offered 3,000/s | 50,618/50,618 | 2,528.5 | 96.1 | 401.6 | 972.2 | 32.0 | 0/9384 |
| fa1 | fresh probes + HOT / 80 VUs | 60,000/60,000 | 2,791.7 | 53.4 | 572.4 | 1,286.9 | 25.1 | 0/0 |
| fp1 | fresh probes + HOT / 1,000 offered/s | 59,328/59,328 | 988.7 | 32.7 | 939.8 | 912.1 | 5.0 | 0/672 |
| fx1 | fresh probes + HOT / 3,000 offered/s | 52,325/52,325 | 2,608.7 | 86.2 | 738.4 | 1,352.3 | 18.6 | 0/7675 |
| ha2 | fresh probes alone / 80 VUs | 60,000/60,000 | 2,760.7 | 53.6 | 604.1 | 1,269.5 | 25.5 | 0/0 |
| m2 | probes + optional settlement placement repeat / 80 VUs | 60,000/60,000 | 2,479.9 | 63.6 | 1,238.4 | 1,523.9 | 15.2 | 0/0 |
| shb1 | fresh baseline / shared 160 VUs | 60,000/60,000 | 3,096.1 | 101.3 | 312.2 | 1,019.1 | 39.5 | 0/0 |
| shf1 | fresh probes + HOT / shared 160 VUs | 60,000/60,000 | 3,212.3 | 99.4 | 581.1 | 1,238.7 | 29.8 | 0/0 |
| shh2 | fresh probes alone / shared 160 VUs | 60,000/60,000 | 3,033.4 | 103.2 | 494.6 | 1,167.1 | 31.6 | 0/0 |
| shp1 | probes alone / shared 160 VUs, 1,000 offered/s | 58,703/58,703 | 978.3 | 40.5 | 928.9 | 902.2 | 5.1 | 0/1298 |


The initial screening arms reused an isolated database with disjoint SKUs; database growth and cache history can influence small differences. The fresh controls use new private PostgreSQL, Redis and broker volumes and the same 1,000-order warm-up. The 80-VU saturation test has no fixed arrival target. Paced rows are separate: 1,000/s for 60 s (80 VUs), and 3,000/s for 20 s (160 VUs). If k6 missed arrivals, those are failed target-rate runs even when every attempted order confirmed. Generator experiments using a shared read-only fixture are separately labeled; compare them only to an equal-load, equal-generator arm. No setup tokens appear in the evidence. The shared-fixture and original results cannot be combined into a cross-arm throughput claim. For the selected-probes 160-VU repeat, the two intervening paced stress runs were not replayed; treat small differences in that pair as directional, not precise gains.

### Correctness and deployment

All selected performance arms reconciled their confirmed-order, inventory and capture ledgers with zero oversell; 26 individual runs have PostgreSQL final-commit windows. On the selected Compose configuration, the following checks also passed on OCI:

- Through the isolated gateway: all six OpenAPI documents; literal evaluator setup, auth tokens, reserve/409, idempotent checkout and order status; duplicated checkout and signed callback retries, owner isolation, unsigned/wrong-amount rejection, multi-quantity orders and projection/notifications. The raw-socket contention case that is skipped by the public test harness passed through its private Compose path (17 units, 80 buyers), together with FIFO waiting-room shedding, per-buyer rate limiting and batch callback validation.
- Failure profiles: a three-second unused hold expired; forced decline released stock; a three-second payment deadline with the provider callback delayed to 30 seconds refunded the captured payment and released stock. Duplicate signed callbacks did not reallocate that unit. These are separate correctness tests, not the zero-decline throughput configuration.
- Ruff lint/format, Pyright, 14 unit/property tests, Go attach package tests and two real PostgreSQL 18 integration tests passed. The integration harness supplied a disposable database instead of starting Testcontainers, retaining normal durability. The original CI pipeline was not re-run remotely by this patch. The actual candidate probe failed closed when its private PostgreSQL dependency was paused and recovered when unpaused.
- Grafana health, endpoint definitions, RED metrics and a Loki log containing the same request correlation ID passed. The ops endpoint's access control and fallback logic were exercised; no live LLM completion or external provider call was tested. Restock suggestions and ETag invalidation were exercised by the gateway projection test. Helm rendering and nearest-store behavior were not rerun.
- With a healthy projector and zero concurrent benchmark traffic, five fresh seed-and-reserve pairs (10 writes) became visible through the catalog gateway **53.2–105.8 ms after API acknowledgment**, polling every 50 ms. This is a small normal-path check, not loaded projection p95. Hard-killing the catalog projector delayed recovery: an initial 10-second check missed the update, and a DLQ check made during that rebalance also exceeded its brief poll. The data later converged. In the independent rerun the updated product became visible **43.101 seconds after starting the post-restart poll**; with every inventory API replica paused after cache TTL, catalog still returned the right value. A known synthetic dead letter then replayed twice with the same event identity, producing one correct listing without changing stock. This is evidence of recovery and replay, not sub-second convergence during a crash.

The isolated study used snapshot `861eee5` against upstream `dfefe69`. Its private routes and fixtures stayed out of production. The subsequent public rollout used the HTTP probes and optional CPU placement only.

## Live settlement comparison

The public gateway received 60,000 unique pre-reserved checkout requests for one SKU per run. A separate OCI VM ran Docker k6 over HTTPS with 80 clients and no pacing. Setup and reservation time are excluded. The final column includes the wait for the last confirmed PostgreSQL commit. Each run matched 60,000 orders to stock and captured amounts with zero oversell.

| Probes | Saga CPUs | Accepted/s | p95 ms | Confirmed/s during load | Drain s | Settled/s incl. drain |
|---|---|---:|---:|---:|---:|---:|
| Python | 6–7 | 3,238 | 33.7 | 655 | 21.43 | 1,501 |
| HTTP via Bash | 6–7 | 3,141 | 38.0 | 1,111 | 13.09 | 1,864 |
| HTTP via Bash | 4,6 | 3,433 | 32.8 | 788 | 25.27 | 1,404 |
| HTTP via Bash | 4–7 | 3,202 | 34.7 | 1,118 | 10.32 | 2,065 |
| HTTP via Bash | 0–7 | 3,130 | 36.4 | 1,741 | 10.18 | 2,044 |
| HTTP via Bash | 0–7 repeat | 3,049 | 37.3 | 1,095 | 13.34 | 1,817 |
| HTTP via Bash | 4–7 repeat | 2,207 | 67.1 | 1,021 | 10.60 | 1,588 |

OCI keeps `SETTLEMENT_CPUS=0-7` and `WORKER_CPUS=6-7`. Both all-CPU trials cleared 3,000 admissions/s and left fewer outstanding orders at the end of arrivals than the original deployment. The two trials varied substantially. During the first, two early Docker samples showed PostgreSQL using 2.33–2.50 logical CPUs, Caddy 1.30–1.63 and Go ingress 1.05–1.35. These samples suggest competition for CPU during arrivals. They do not isolate a single bottleneck.

The separate hot SKU race admitted exactly 500 of 5,000 reservations and returned 4,500 sold-out responses. [Run IDs, commit counts and ledger checks](loadtest/results/oci-probes-live.json).

Recreating services also refreshed older inventory and checkout API images. The first two rows compare deployments and cannot isolate probe overhead. The wider CPU trials took place after a break on the same live database. These short bursts measure neither steady-state capacity nor a full shopping journey.

## PostgreSQL and gateway profiling

On Dec 26 the original OCI API and generator ran Docker k6 1.3.0 through public HTTPS. Each fixed-count trial used 80 clients, 60,000 pre-reserved orders on one SKU and no arrival pacing. PostgreSQL commit timestamps identify the actual confirmations. [All runs including failed attempts and one-second bins](loadtest/results/oci-gateway-wal.json) use the same settlement and reconciliation scripts as above.

| Trial | Accepted/s | p95 ms | Confirmed/s during arrivals | Settled/s incl. drain |
|---|---:|---:|---:|---:|
| Starting deployment | 2,322 | 81.6 | 1,750 | 1,904 |
| WAL recycling, zero initialization off | 2,228 | 47.8 | 1,976 | 1,874 |
| Same with HTTP/1.1, 17 errors | 2,298 | 44.7 | 1,765 | 1,917 |
| HTTP/2, zero initialization on, fdatasync and group commit delay | 2,619 | 46.6 | 1,871 | 2,093 |
| Include ignored records in notifier batch spans | 2,792 | 41.1 | 1,913 | 2,037 |
| Switch k6 traffic to HTTP/1.1 | 2,991 | 37.3 | 1,856 | 2,325 |
| Restore open_datasync and zero commit delay | 2,998 | 36.4 | 2,127 | 2,347 |
| Limit compression to reads and tune Caddy GC | 3,221 | 35.0 | 1,258 | 2,002 |
| Raise saga CPU shares to 2,048 | 3,083 | 37.0 | 1,227 | 1,989 |
| Restore 256 shares and batch relay callbacks | 3,259 | 35.1 | 2,023 | 2,253 |

These sequential trials share database history and checkpoint cycles. The highest drain-inclusive rate came before the last changes. Treat individual differences as observations, especially where the gap is small. The 17 inventory attachment failures left holds that expired and returned all 17 units. The other 59,983 orders matched payments and stock.

- PostgreSQL samples showed writers waiting on WALWrite and WalInitSync. OCI uses `POSTGRES_MIN_WAL_SIZE=8GB` to recycle segments between bursts on its 100 GB volume. The default remains 1 GB. Keep fsync, synchronous commits, WAL zero initialization and open_datasync. Changing WAL allocation alone did not improve settlement.
- Caddy pprof attributed 33.55% of CPU samples to Syscall6 in the notifier trial. With HTTP/1.1 the share fell to 26.85% and average gateway CPU across four snapshots fell from 1.26 to 0.96 logical cores. Production offers HTTP/1.1 and HTTP/3. HTTP/2 multiplexing is unavailable on this deployment. The k6 tests exercise HTTP/1.1 only after the switch. Caddy compresses GET responses and has a 256 MiB soft Go memory limit.
- The relay forwards PostgreSQL's UTF-8 JSON directly. One poll wakes asyncio once for multiple delivery reports. Every future keeps its own outcome, so a rejected delivery still stops deletion at the acknowledged prefix. A consumer can batch across unsubscribed entries and only advance past them after success. Failure falls back to ordered single-event handling.

### Paced and longer runs

The 20-second target of 3,000/s with 120 VUs failed in both trials. In the first k6 issued 45,304 requests and reported 14,699 drops. Its profiler build overlapped the workload and the initial gateway profile failed, so this is a diagnostic baseline only. The final trial issued 57,615 with 2,387 dropped iterations. Every issued checkout succeeded. Scheduler counts at the duration boundary differ slightly from exactly 60,000. The final trial confirmed 1,899/s during arrivals and 2,280/s including 5.25 s of drain. Dropped iterations do not count as HTTP errors. All unused reservations expired.

For reproduction run the k6 checkout command above from the dedicated generator with the public base URL, a fresh run ID and `N=60000 VUS=120 RATE=3000`. Run the read-only settlement and reconciliation scripts on the API host after drain. Use the actual accepted count for reconciliation and wait for unattempted holds to expire. For the longer fixed-count run use `N=108000 VUS=80 RATE=0`.

### Checkpoint tail latency

The first unprofiled 108,000-order trial coincided with a checkpoint syncing for 5.945 seconds. PostgreSQL logged statements taking over 2.5 seconds. The gateway returned 107,910 successful checkouts and 90 errors. The ledger contained 107,924 distinct confirmed orders. Fourteen additional orders committed despite an ambiguous HTTP outcome. Retrying must reuse the same reservation and idempotency key. We validated the ledger against the actual committed count and marked the HTTP comparison failed.

To reduce bursts of dirty pages, PostgreSQL now requests writeback after 512 KiB of backend writes and 128 KiB of checkpoint writes. On OCI, reloadable settings were applied with ALTER SYSTEM without restarting PostgreSQL. Reset these overrides when changing the mounted defaults. The production Go ingress allows 3 seconds per attachment attempt, 5 seconds per database batch and 7 seconds for checkout. Once a shared batch starts, a disconnected client cannot cancel writes belonging to other customers. The server allows time for a running batch to finish. These bounds reduce ambiguity but cannot eliminate it when networks or storage fail.

The repeat returned 108,000 successes with 35.2 ms p95 and reconciled every payment. Acceptance was 3,160/s over 34.18 seconds. PostgreSQL confirmed 79,236 during arrivals (2,318/s), then needed another 19.47 seconds to finish (2,013/s including drain). Five consecutive full seconds exceeded 3,000 commits/s. That peak did not persist. No checkpoint completed during this repeat, so it cannot prove the same stall was resolved.

The 30-second paced test at 3,000/s with 160 clients admitted 85,968 orders and k6 reported 4,033 dropped iterations. All issued requests succeeded. The database confirmed 32,198 orders during arrivals (1,073/s) and completed the rest in 18.66 seconds (1,766/s overall). A sample during the burst showed 38,922 orders in CONFIRMING, 9,559 awaiting payment and 29,894 confirmed. This is why we separately tested the inventory and checkout event batch size.

A separate 60,000-order run increased the inventory and checkout consumer limit from 96 to 256 events. It settled 2,081/s including drain versus 2,253/s in the earlier 96-event relay trial. We restored 96. The two trials also differed in checkpoint history and writeback settings.

## Inventory confirmation and PostgreSQL writes

On Dec 26 we tested the supplied optimization notes against f82270b on the existing 4 OCPU OCI host. The generator ran Docker k6 1.3.0 over public HTTPS from the separate 2 OCPU VM. Each checkout uses a pre-reserved unit on one SKU. Payment delay stayed at 0.5–5 s, with decline probability zero for throughput runs. PostgreSQL synchronous commit stayed on.

The old grouped confirmation query sometimes scanned the partial expiry index to find pending reservations. One plan examined 21,182 entries for 96 IDs. We now lock the matching reservations in ID order, materialize them and only then evaluate payment state. The fast path requires a complete set of fresh claims for one SKU and epoch. A mismatch rolls back the transaction before the single-command fallback. One ordered insert emits every version, with a reverse running quantity sum to reconstruct intermediate stock. Run `docker compose exec -T inventory-worker python - < scripts/check_confirmations.py` for a rollback-only check with shuffled IDs, mixed quantities, decoded events and duplicate delivery.

| 96-command rollback probe | Three SQL times in ms |
| --- | --- |
| Original | 40.782, 24.238, 26.624 |
| Ordered bulk outbox alone | 26.765, 22.620, 20.266 |
| Primary key locks alone | 5.700, 5.006, 4.829 |
| Both | 4.144, 4.133, 4.937 |

Checkout outbox heap records accounted for 105 MB of a 355 MB WAL sample. The relay forwards JSON without field searches. In a separate 15,000-row rollback probe, changing JSONB to JSON reduced median insert time from 94.3 to 59.5 ms, read time from 29.9 to 8.3 ms and WAL from 15.90 to 14.58 MB. The 60k live comparison showed mixed results. Drain the checkout outbox before applying migration 20261226193000, which rewrites the table. Recreate checkout workers, API and ingress to refresh prepared statements. We reverted a separate experiment constructing checkout events in SQL because it added database work without a clear gain.

### Public comparisons

All rates are orders per second. Active counts unique CONFIRMED commit timestamps between the first and last k6 scenario timestamps. Overall includes the tail through the last confirmation. The complete [measurements](loadtest/results/oci-inventory-confirmation.json) include individual seconds, run IDs, errors and ledger totals.

| Fixed count and clients | Change | Accepted | Active | Overall | Drain s | Checkout p95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 60k / 80 | f82270b | 3,086 | 1,236 | 1,714 | 15.56 | 36.4 |
| 60k / 80 | Same with equal shares | 3,076 | 1,621 | 2,183 | 7.98 | 38.2 |
| 60k / 80 | Inventory change, equal | 2,808 | 2,461 | 2,271 | 5.05 | 42.6 |
| 60k / 80 | Inventory change, original | 3,137 | 2,276 | 2,483 | 5.04 | 35.7 |
| 60k / 80 | Inventory + checkout JSON, original | 3,048 | 2,348 | 2,426 | 5.05 | 36.4 |
| 60k / 80 | Both, equal (retained) | 2,828 | 2,442 | 2,284 | 5.05 | 44.5 |
| 60k / 80 | Both, equal + 200 µs commit delay | 2,866 | 2,471 | 2,299 | 5.16 | 41.7 |
| 108k / 128 | Inventory change, original | 3,891 | 1,312 | 1,786 | 32.73 | 46.6 |
| 108k / 128 | Both, intermediate | 3,281 | 1,791 | 1,913 | 23.54 | 52.3 |
| 108k / 128 | Both, equal (retained) | 2,485 | 2,249 | 2,222 | 5.16 | 69.3 |

Original production CPU shares favored gateway, Redis, ingress and attach 65,536 to 256 over settlement. Intermediate used 2,048 to 1,024 and kept background consumers at 256 on CPUs 6–7. Equal assigns all these roles 1,024 shares on CPUs 0–7. PostgreSQL kept 8,192 throughout. Leave both CPU lists blank on other hosts to allow all CPUs. We kept equal shares for the shorter backlog on the long run, accepting slower admission. The gain from adding commit delay was below 1% overall in one pair, so we reset it. Checkpoint history varied across runs. The long original-shares test overlapped a 4.05 s checkpoint sync. These are sequential observations, not isolated causal estimates.

### Paced verification

Use `MODE=checkout N=90000 RATE=3000 VUS=160 STRICT=1` on the dedicated generator. The earlier baseline accepted 2,864/s and confirmed 1,073/s during arrivals (1,766/s overall). Two runs with the retained settings produced the following results. Both failed the scheduled-arrival thresholds.

| Run | Issued and confirmed | k6 dropped | Accepted/s | Active/s | Overall/s | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bench-1798312844281 | 58,776 | 31,227 | 1,951 | 1,757 | 1,530 | 8.28 |
| bench-1798313197368 | 83,183 | 6,818 | 2,771 | 2,486 | 2,371 | 5.06 |

k6 reported slightly more dropped iterations than unused reservations. After TTL expiry 31,224 and 6,817 units respectively were available. Both runs passed `CHECK_PROJECTIONS=1` on loadtest/reconcile.sh, including captures, reservations, stock versions, sales and notification recipients. A separate 5,000-request hammer on 500 units granted 500 and returned 4,500 sold-out responses. Zero oversell in every run.

The repeat reached 3,000 confirmations/s in 8 of 29 full seconds. Sampling active client backends every 100 ms across those full seconds found 2,183 of 3,051 observations in WALWrite or WalWrite. These include lock waiters and the writer doing I/O. They do not measure disk utilization. Next isolate the number of durable commits per checkout, particularly the separate key binding, attachment and order writes. Preserve crash recovery and retry semantics. Sustained 3,000 confirmations/s remains open.

## WAL writes and commit frequency

We measured the existing 4 OCPU OCI server through the public gateway. The second OCI VM ran k6 1.3.0 with `MODE=checkout STRICT=1 N=60000 VUS=80 RATE=0`. Payment delay was 0.5–5 seconds. The first number in each throughput comparison counts HTTP admissions. Active counts unique confirmed commits during arrivals. Overall divides the final count by elapsed time through the last confirmation. The setup pre-reserves one unit per order and is outside these intervals.

The original binding, attachment and order queues each have four independent writers. The first heap records in the baseline WAL included 19,737 checkout key inserts, 16,500 reservation locks and 17,686 order inserts in separate committed transactions. This classification is approximate because other inventory operations also lock reservations. Sharing a commit across unrelated requests at one stage preserves the original durability boundary. Skipping the key binding before attachment would risk attaching two different reservations on conflicting retries. No run removed that check.

For new measurements run the following from the backend release directory. Start sampling before starting k6. Pick the last sample at or before the k6 start and the first sample at or after the final confirmation reported by settlement.sh. Run the second command promptly before the server recycles the segments.

```sh
docker compose exec -T -u postgres postgres sh -s -- sample < loadtest/wal.sh
docker compose exec -T -u postgres postgres sh -s -- commits "$START_LSN" "$END_LSN" < loadtest/wal.sh
```

Each sample gives epoch seconds, insert LSN, normal WAL write count, bytes written, write milliseconds, fsync count, WAL bytes generated and current WAL write waiters. Subtract cumulative counters between samples. These are cluster observations that can include other work and statistics reporting lag. Under open_datasync the write itself is synchronous, so zero separate fsync calls is expected. A WAL write is neither a count of transactions nor a physical device IOPS measurement.

### Recovery during profiling

While checking the sampler with an external one-second timeout in the PostgreSQL container, the postmaster logged an untracked child terminated by SIGTERM and restarted its backends. PostgreSQL was unavailable from 19:48:31 to 19:51:51 UTC on Dec 26. WAL replay took 151 seconds followed by a recovery checkpoint. The pre-reservation step of bench-1798314491280 failed with HTTP 503 before any checkout. All 60,000 units returned to availability. Both checkout workers were recreated. Public and private regression checks passed. The preceding 60,000 confirmed orders passed extended reconciliation after recovery. Use the script's built-in sample count instead of an external timeout, e.g. `sh -s -- sample 2` for a quick check.

### Redis decision

The live Redis service uses a 256 MiB limit, volatile-lru eviction and an append-only file synced every second. This fits rate limiting. An expiring authoritative reservation could be evicted before expiry, and recent writes could be lost on restart. A durable Redis inventory would need isolated memory, no eviction, persistence before acknowledgment, atomic event recording and a tested recovery protocol with checkout. Retain the existing transactional stock and outbox updates in PostgreSQL.

### Queue experiments

[Raw summaries and per-second confirmations](loadtest/results/oci-wal.json) include the 11 completed trials. All 696,000 submitted orders were confirmed with matching captures, zero oversell and zero dropped iterations in these fixed-count tests. These were closed-loop tests, without a scheduled arrival target. The interrupted setup is excluded. Sequential runs share checkpoint and cache history. The 1 ms experiment generated 290 MB of full-page images versus 8 MB on the single-queue trial, so queue settings alone cannot explain the spread.

| 60k / 80 clients unless specified | Commit records | WAL writes | Accepted/s | Active/s | Overall/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 71,973 | 18,426 | 2,955 | 2,556 | 2,364 |
| One queue per stage | 35,190 | 19,465 | 2,833 | 2,480 | 2,305 |
| One shared writer, one attachment queue | 30,297 | 18,847 | 2,797 | 2,416 | 2,265 |
| Two queues per stage | 45,362 | 16,582 | 2,437 | 2,200 | 2,022 |
| Two with 1 ms wait for small batches | 38,316 | 14,791 | 2,226 | 2,060 | 1,719 |
| Original with shared notification inserts | 70,184 | 20,396 | 3,007 | 2,546 | 2,401 |
| Also group all stages by buyer | 68,627 | 19,760 | 2,959 | 2,535 | 2,364 |
| One key writer only | 59,849 | 22,000 | 2,550 | 2,194 | 2,102 |
| Original repeat | 71,954 | 20,399 | 2,950 | 2,546 | 2,360 |
| Original 96k / 160 clients | 71,008 | 21,599 | 3,473 | 2,504 | 2,255 |
| Four shared writers, four attachment queues | 54,585 | 15,932 | 2,066 | 2,022 | 1,674 |

Kept the original configuration. One shared writer cut commit records per order from 1.200 to 0.505 but left the WAL write count slightly higher. PostgreSQL already amortizes writes across parallel transactions. The notification variant gained 1.5% overall in one run but fell slightly during arrivals and coupled failures across partitions.

The 160-client test exceeded 3,000 confirmations/s in 8 of 27 full seconds. Final settlement took another 14.94 seconds. An early measurement counted only 90,160 orders while inventory already showed 96,000 confirmations. Use `loadtest/settlement.sh RUN START END EXPECTED` with the expected count as the fourth argument. The script now reads both reports in one repeatable-read snapshot and fails if timestamps are missing or the count differs. The corrected rerun matched 96,000 and the negative check rejected 96,001.

## WAL bytes per order

Incident analysis reports unavailable metric windows as unknown and can still use log samples. The logs-only regression test covers this degraded path.

For the Dec 27 pass we compared PostgreSQL WAL records, full-page images and container CPU across the original services. The 60k baseline used approximately 1,212 µs of database CPU, 303 µs of checkout ingress and 247 µs of gateway CPU per order. These are cgroup deltas, not response times. They include some background and reconciliation work. The live k6 tests used a separate OCI generator, one pre-reserved SKU over HTTPS, synchronous commit, normal fsync, signed callbacks delayed 0.5–5 seconds and zero simulated declines.

- **Order updates.** In a rollback experiment on 20,000 fresh orders, lease, capture and confirmation updates generated 31.41 MB of WAL at default packing, 27.50 MB at fillfactor 75 and 23.60 MB at 55. We kept 55 for new pages. More free space allows more same-page updates but can increase table size. The status and scheduling indexes still require index maintenance. We rejected a generated deadline column requiring a rewrite. An action-only index would miss pending single-payment orders with cleared actions.
- **Index locality.** For UUIDv7 reservations from 2026-12-26 20:18 UTC, both Go and Python change only the version nibble to UUIDv8 for the order. The timestamp and random bits stay intact. The previous UUIDv5 derivation still applies to older reservations and other UUID versions. Both paths were deployed before the boundary. The reservation time decides on every retry. Preserve the boundary across migrations. The mapping is reversible, so every order read still checks ownership. On the baseline, full-page images for order and payment primary keys accounted for about 115 MB combined. The first ordered-ID run reduced these to under 0.1 MB combined, although other tables generated more images. Checkpoint timing varies.
- **Outbox.** Inline LZ4 compression at a 512-byte target brought little benefit and was reverted. Checkout now stores a complete event once. The relay reconstructs redundant transport headers from that envelope, retaining trace context and any explicit overrides. Full-header rows still work. Deploy the new checkout relay before new producers. Drain compact rows before rolling back a relay. Keep the new ID mapping on rollback. Checkout outbox record bytes fell from 3,080 to 2,532 per order in adjacent runs. Property tests compare the reconstructed headers with the event library.
- **Observability.** The Go paths now expose route, service, method and status metrics with the Python latency buckets. Structured errors reach Loki through Vector. The incident endpoint compared Prometheus windows and returned three injected 401s with the expected correlation ID. Gemini returned an analysis on retry. When the provider was unavailable, telemetry was still accessible. The fallback now compares windows and suggests a check for the most common sampled status.

[Eight public runs, per-second commits and WAL breakdowns](loadtest/results/oci-wal-bytes.json). Each row after the compression trial builds on the previous retained change. Rates are unique orders per second. Active counts commits from the first request through the last HTTP response. Overall includes the final drain. p95 measures checkout HTTP latency in ms. WAL is cluster bytes per accepted order.

| Change | Orders / clients | Accepted | Active | Overall | p95 | Drain s | WAL B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| dd8e240 | 60k / 80 | 2779.1 | 2388.1 | 2250.8 | 43.8 | 5.07 | 13277 |
| LZ4 (reverted) | 60k / 80 | 2524.4 | 2180 | 2080.4 | 47.6 | 5.07 | 14662 |
| Ordered IDs | 60k / 80 | 2637.2 | 2233.3 | 2152.9 | 44 | 5.12 | 14091 |
| Go metrics | 60k / 80 | 2999.4 | 2556.2 | 2392.4 | 40.3 | 5.08 | 10785 |
| Compact headers | 60k / 80 | 2877.4 | 2461.3 | 2314.4 | 42.2 | 5.07 | 10287 |
| Page space | 60k / 80 | 3060.4 | 2630.3 | 2442.2 | 38.7 | 4.96 | 10259 |
| Final | 96k / 120 | 3175.5 | 2871.5 | 2604.4 | 57.7 | 6.63 | 10440 |
| Final | 120k / 144 | 3091 | 1725.1 | 1778.3 | 64.8 | 28.66 | 10339 |

All 576,000 matched confirmations, captures and reservations with zero oversell and no unexpected HTTP errors. Both larger runs also matched catalog stock, sales and recipients. A separate 64-client race (bench-1798317371998) returned 500 holds and 4,500 sold-out responses for 500 units. The 80-client baseline to page-space comparison reduced total WAL by 22.7%, and attributed record bytes excluding images from 11,031 to 10,238 (7.2%). These are sequential trials with different checkpoint phases. Individual changes cannot be credited with the full speedup.

At 120 clients, 86,807 orders committed during 30.231 s of arrivals. The 24 complete seconds after the maximum 5 s callback delay averaged 3,221/s, with 20 seconds at or above 3,000. **The full-window target remains open.** At 144 clients checkout outbox depth reached 84,827 near the end of arrivals. At epoch 1798317202, 26 sessions waited for WAL writes with no write count change across 0.8 s. Payment retries occurred and the backlog drained. This explains part of the stall, without establishing its underlying storage cause. Avoid increasing concurrency to chase admission. Next isolate disk latency under checkpoint load against broker I/O.

Use Docker k6 with MODE=checkout STRICT=1 RATE=0, N and VUS from the table. Use the settlement audit and loadtest/wal.sh sample as above. Before WAL recycling, pipe the script to `docker compose exec -T -u postgres postgres sh -s -- relations START_LSN END_LSN` using samples bracketing the first request and final confirmation. It groups records by first referenced public relation using current database and file IDs. Avoid DDL between measurement and analysis. Totals exclude unmapped records. The measurement window excludes pre-reservation and may end before asynchronous projections finish.

## Public capacity checks

Dec 27 IST, revision a71e400. [Complete k6 summaries, commit counts and catalog buckets](loadtest/results/oci-capacity.json). The separate OCI generator ran Docker k6 1.3.0 against the public HTTPS endpoint. Each run used one hot product, one unit per iteration, 1,000 test identities and normal signed callbacks with simulated declines set to zero. No configuration changes between runs.

- `smoke` makes a live reservation and then checks out, without browsing or polling. `checkout` pre-reserves before starting the clock. Use loadtest/sale.ts with STRICT=1, MODE, N, VUS and RATE as shown (fixed means RATE=0). k6 dropped iterations were never issued. Shed counts are explicit HTTP 429 replies with Retry-After. Every paced run with either fails the strict threshold.
- Active measures PostgreSQL confirmation commits during arrivals. Warm averages complete seconds after 5 s. Overall includes the final payment drain. Rates are orders/s. p95 is elapsed ms per issued iteration, including both calls for a successful smoke iteration. The first two runs included light stock probes. Part of the 500/s test overlapped reconciliation of the preceding run and an isolated recovery drill. These are short live trials, not a guaranteed limit.

| Mode | N | VUs | Rate | Dropped | Shed | Paid | Accepted/s | Active | Warm | Overall | p95 | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| smoke | 9000 | 48 | 150 | 0 | 0 | 9000 | 150.0 | 142.6 | 149.9 | 138.3 | 11 | 5.07 |
| smoke | 22500 | 100 | 250 | 0 | 24 | 22476 | 249.7 | 242.0 | 249.8 | 236.3 | 14 | 5.10 |
| smoke | 27000 | 100 | 300 | 0 | 15 | 26985 | 299.8 | 290.3 | 299.9 | 284.4 | 15 | 4.86 |
| smoke | 45000 | 64 | 500 | 7300 | 1332 | 36368 | 404.0 | 388.2 | 398.1 | 382.6 | 278 | 5.05 |
| checkout | 108000 | 30 | fixed | 0 | 0 | 108000 | 2028.0 | 1913.0 | 2007.7 | 1850.8 | 21 | 5.10 |
| checkout | 120000 | 170 | 2000 | 12314 | 0 | 107687 | 1767.4 | 1676.5 | 1812.1 | 1631.3 | 42 | 5.08 |

All 310,516 accepted orders matched confirmed inventory and captured payments. Zero oversell and zero unexpected HTTP errors. The 150/s run passed all strict thresholds. The 250/s and 300/s runs both shed a small number of reservations.

At 30 clients, pre-reserved checkout completed every order in 58.35 seconds including drain. After the initial payment window the slowest rolling ten seconds averaged 1,710 confirmations/s. In the 300/s reserve-plus-checkout test the same measure was 293/s. The 500/s trial is not sustainable at that client count. The 2,000/s scheduled checkout test also missed its target despite every issued request succeeding.

**Catalog and recovery.** During the 500/s test, 34 independent probes timed a public HTTPS reservation until the new quantity appeared in the store listing, polling every 100 ms. The maximum was 1.159 s. Global projector histograms included 84,501 of 85,123 events within two seconds and all within five. At 300/s all 55,233 observed events projected within half a second. Histogram windows include surrounding activity.

An isolated consumer used a separate Redpanda group and disposable PostgreSQL database. It exited immediately after the real catalog projection committed and before acknowledging partition 0 offset 590049. The next process resumed at that offset, projected exactly one sale in total and advanced to 590050. This tested the commit-to-ack race without stopping the deployed projector. A private Chromium context loaded 20 items from Vercel and paid for Kaju Katli at BLR-001 through CONFIRMED.

## Inventory reservation contention

Live OCI, Dec 27 IST. [Per-run requests, PostgreSQL commits and profile samples](loadtest/results/oci-reservations.json). All trials used Docker k6 on the second VM against public HTTPS with `MODE=smoke STRICT=1`. One iteration reserves a real unit on one SKU and checks out that hold. No pre-reservation. The payment mock used signed delayed callbacks and zero injected declines. The scenario excludes browsing and client-side status polls. The SKU is seeded without the optional flash flag. Flash admission intentionally limits each flagged SKU to 50 tickets/s on this deployment.

**How contention changed.** Caddy used to distribute all reservations over three FastAPI replicas. Each replica formed small batches and competed for the same stock row. At 800 scheduled journeys/s the three queues averaged about two requests per SQL call. A short Python batching window helped, but CPU stayed high. Caddy now sends authenticated reservation POSTs to the inventory Go service. A Redis script checks the cached flash flag before charging the same IP and user limits as Python. Cache misses, flash sales, traced requests and compatibility cases still go through FastAPI. Both services use the same PostgreSQL function, including quantity checks, per-buyer limits, idempotent replays, expiry and outbox insertion. The Go service does not own any stock counters.

The Go queue has one drain per active store/product pair in the process. It waits up to 5 ms from the first queued arrival for groups below 12. While a batch is in PostgreSQL, the next fills without holding the mutex. SQL receives ordered input arrays and the service waits for successful command completion before replying. Queues disappear when empty. The Go queue discards expired work before dispatch with 429 and Retry-After. Its budget is 500 ms and the in-flight limit is 512. Database timeouts after dispatch are ambiguous, so clients should retry with the same idempotency key. PostgreSQL still serializes decisions if multiple instances submit concurrently.

Rates are unique orders per second. Active counts commits during arrivals. Overall includes the last confirmation. p95 is reserve and checkout HTTP time together. Dropped means k6 never issued the iteration. Fixed means RATE=0 with 128 concurrent clients over 60,000 iterations. Strict tests fail on any shedding, unexpected error or missed scheduled work.

| Version | Rate | N | VUs | Dropped | Shed | Errors | Paid | Accepted/s | Active/s | Overall/s | Reserve p95 ms | Both p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original Python | 800 | 36000 | 128 | 592 | 350 | 0 | 35059 | 779 | 728 | 701 | 37.3 | 59 |
| Python + 6 ms | 800 | 36000 | 128 | 108 | 22 | 0 | 35871 | 797 | 745 | 717 | 33.6 | 54 |
| Go + 3 ms | 800 | 36000 | 128 | 82 | 74 | 0 | 35845 | 796 | 744 | 718 | 10.6 | 24 |
| Go + 3 ms | fixed | 60000 | 128 | 0 | 39 | 0 | 59961 | 1732 | 1624 | 1510 | 62.2 | 129 |
| One writer + 6 ms | fixed | 60000 | 128 | 0 | 121 | 3 | 59876 | 1517 | 1449 | 1345 | 65.9 | 140 |
| Retained | fixed | 60000 | 128 | 0 | 0 | 0 | 60000 | 2118 | 1911 | 1706 | 42.7 | 89 |
| Retained | 1500 | 90000 | 192 | 23970 | 148 | 0 | 65883 | 1092 | 1031 | 1010 | 183.9 | 443 |
| Retained | 800 | 36000 | 128 | 65 | 0 | 0 | 35936 | 798 | 749 | 718 | 13.4 | 28 |
| Retained | 3000 | 135000 | 256 | 50360 | 130 | 0 | 84511 | 1875 | 1717 | 1640 | 111.4 | 231 |
| Retained | 500 | 30000 | 160 | 0 | 0 | 0 | 30000 | 498 | 476 | 461 | 9.9 | 18 |
| Retained | 1000 | 60000 | 256 | 1307 | 11 | 0 | 58682 | 978 | 930 | 903 | 14.7 | 32 |
| Two writers + 12 ms | 1000 | 60000 | 256 | 2156 | 44 | 0 | 57801 | 963 | 915 | 884 | 19.0 | 35 |
| Retained | 750 | 45000 | 256 | 2612 | 22 | 0 | 42367 | 706 | 671 | 650 | 168.5 | 452 |

All 661,792 accepted orders matched captures and confirmed reservations with zero oversell. The clean 60-second paced run at 500/s issued every scheduled iteration. It confirmed 28,633 during arrivals and all 30,000 after 4.94 s of drain. The retained 60,000-iteration fixed-count run and this paced run passed strict thresholds. The other eleven runs did not. The 1,000/s comparison rejected two writers and a longer wait because they shed more and settled fewer orders. The 750/s run saw WAL waits in all 33 samples. Variable stalls make a single run an unreliable estimate of longer-term capacity. A separate 5,000-request race for 500 units (bench-1798320462982) granted 500 and returned 4,500 sold-out responses.

**Matched 800/s comparison.** Across 33 approximately one-second samples, inventory lock waits appeared in 27 snapshots before and 2 after. WALWrite waits appeared in 32 snapshots in both runs. Mean reservations per SQL call rose from 2.04 to 4.99. Reservation p95 fell 64%, with no 429s on the retained run. These are short sequential runs, not controlled disk benchmarks. k6 still dropped 65 iterations in that run.

**What we retained.** The first Go version used a 3 ms delay only when a queue started. The single-writer arm used 6 ms, one writer per checkout stage and a longer queue budget. A three-request reservation batch hit its two-second SQL timeout. We restored four checkout lanes. The final version uses an age-based batch window and allows Caddy to keep up to 512 idle connections per upstream for reserve and checkout. Sampled gateway CPU per inserted order fell from roughly 888 to 470 µs between the first and final 128-client Go trials. Timing, CPU load and checkpoint phase all varied.

**Ceiling.** The clean fixed-count run spent 28.33 s issuing reservations and checkouts plus 6.85 s draining confirmations. At a scheduled 3,000/s, 256 virtual users could not keep up. The live projector histogram recorded 169,229 events in the surrounding interval, all within two seconds. Profiling saw inventory locks in 23 and WAL writes waiting in 29 of 33 samples. The database alone used approximately 1.14 ms of CPU per inserted order, the gateway 0.53 ms. At 3,000/s the entire eight-vCPU machine has only 2.67 ms per order. Observed container CPU was about 3.33 ms per inserted order during the sample. This estimate excludes some drain work and is not a precise capacity model. Reaching the target requires less work across the whole pipeline.

## HTTP throughput and confirmed orders

[Public OCI k6 summaries and per-second PostgreSQL commit counts](loadtest/results/oci-http.json). Two VMs in Mumbai, with the full service stack on the same eight-vCPU VM. The generator ran Docker k6 1.3.0. Use MODE=smoke, STRICT=1, RATE=0, N=144000 and VUS=160 with a fresh RUN_ID for the longer fixed-concurrency test. The scheduled test used RATE=2000, N=120000 and VUS=320. Each iteration requests one unit of the same non-flash SKU and checks it out. No pre-reservation, catalog browsing, client polling or injected payment declines. Flash-flagged SKUs retain the waiting room.

HTTP/s counts reserve and checkout calls that returned during the measured scenario, including rejected requests. It excludes setup and teardown. The baseline figure is derived from two successful calls per iteration. Subsequent runs count the calls separately. Accepted/s counts orders. Active/s counts unique confirmed commits during arrivals. Overall/s includes the final payment drain. p95 covers the two client calls in ms. A fixed client count allows arrivals to slow during a stall.

| Trial | Clients | HTTP/s | Accepted/s | Active/s | Overall/s | p95 | Paid | Shed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bd08180 | 128 | 4591 | 2295 | 2035 | 1718 | 82 | 60000 | 0 |
| Cache + headers | 128 | 4526 | 2263 | 2017 | 1701 | 84 | 60000 | 0 |
| Routes first | 128 | 4592 | 2296 | 2036 | 1900 | 81 | 60000 | 0 |
| Longer run | 160 | 4759 | 2380 | 2271 | 2178 | 97 | 144000 | 0 |
| Paced 2,000/s | 320 | 3274 | 1634 | 1557 | 1490 | 313 | 98146 | 404 |
| Repeat | 160 | 3151 | 1574 | 1515 | 1491 | 276 | 143766 | 153 |
| 6 s DB deadline | 160 | 4432 | 2216 | 2109 | 2056 | 107 | 143981 | 19 |

At 128 clients the original and route-priority builds had nearly identical active throughput. The larger Go token cache indexes 16 digest bits while still matching the complete hash and enforcing expiry. Both Go roles use GOGC=300 and a 256 MiB soft memory limit. Batched inventory confirmations store only the order flag and optional trace in headers. The relay derives the redundant fields from the envelope. Deploy compatible readers first and drain compact rows before reverting to older readers. A 96-order rollback check verifies exact delivered headers and ordered stock snapshots. The gateway matches the two busiest authenticated routes first after the evaluation and preflight guards.

The first 160-client run completed 288,000 HTTP calls in 60.514 s. All 144,000 orders paid, including 137,422 within that window. The final 6,578 settled in 5.62 s. The global catalog histogram recorded 288,003 events within two seconds in the surrounding interval. The 2,000 journeys/s paced run missed the target. It issued 98,550 of 120,000 planned reservations and shed 404. k6 reports 21,449 drops, one fewer than the difference between the plan and issued count. An overlapping WAL checkpoint was observed. These tests do not establish 4,000 paid orders/s.

The repeat shed 153 requests and 81 attempts returned errors. The 81 remaining holds expired, leaving 234 units available. A 2.4 s row lock on a synthetic SKU reproduced a 503. The production override now allows six seconds for a dispatched reservation batch while retaining the 500 ms queue budget. Retry ambiguous responses with the same idempotency key. The last test had zero unexpected errors but missed strict thresholds with 19 rejections. Its 64.971 s arrival window was followed by 5.05 s of drain. Storage stalls and varying load make the timeout's independent throughput effect uncertain.

All seven runs matched confirmed reservations, orders and captures with zero oversell. The four larger runs also matched projected quantities, sales and notification recipients. In the final catalog measurement, 524 of 288,225 events took over two seconds, all within five seconds. A separate 64-client race (bench-1798365147378) granted exactly 500 of 5,000 requests against 500 units. The other 4,500 returned sold out.

## PostgreSQL write pressure

[Public OCI results with commit counts, WAL and lock samples](loadtest/results/oci-write-pressure.json). Same two machines and HTTPS path as the previous table. Docker k6 runs MODE=smoke STRICT=1 on one SKU. The first six trials use N=60000 VUS=160 RATE=0. The next two use N=144000 RATE=0. The last schedules N=180000 VUS=256 RATE=3000. Paid counts reconciled captures. Active/s measures confirmation commits during arrivals and overall/s includes drain. p95 is the client reserve plus checkout time in ms. WAL is cluster-wide bytes per paid order, including other activity during setup and reconciliation.

| Change | Clients | Paid | Shed | p95 | Accepted/s | Active/s | Overall/s | WAL/order |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 160 | 60000 | 0 | 96 | 2473 | 2166 | 2047 | — |
| Control repeat | 160 | 60000 | 0 | 97 | 2450 | 2149 | 2029 | 11572 |
| Bulk SQL | 160 | 59768 | 232 | 302 | 1614 | 1433 | 1421 | 11612 |
| Bulk repeat | 160 | 60000 | 0 | 104 | 2320 | 2041 | 1942 | 11384 |
| JSON + workers | 160 | 60000 | 0 | 102 | 2380 | 2093 | 1979 | — |
| 400 µs delay | 160 | 60000 | 0 | 116 | 2137 | 1885 | 1811 | 11917 |
| High concurrency | 192 | 143355 | 645 | 417 | 1343 | 1315 | 1281 | 14240 |
| Lower concurrency | 144 | 143976 | 24 | 112 | 1986 | 1915 | 1855 | 15226 |
| Paced 3,000/s | 256 | 143628 | 96 | 148 | 2388 | 1926 | 2008 | 11478 |

**Findings.** All 790,727 paid orders matched their captures and reservations, with zero oversell. At 3,000/s the generator issued 143,724 attempts against 180,000 planned. k6 counted 36,277 dropped iterations, one more than the difference at the scenario boundary. Of the 143,628 admissions, 115,830 committed during arrivals. The remaining 27,798 took another 11.4 s. The first timestamp check ran before settlement finished. The retry verified all 143,628 commit times. The best sliding 60-second window in that run was 2,043/s, even with a one-second peak of 4,000. Strict thresholds failed on every run with shedding.

**Pressure.** The control repeat saw WAL waits in 60 of 61 active samples and inventory locks in 17. The 192-client test reached 34 WAL waiters. The 144-client test crossed a WAL-triggered checkpoint and generated 150,243 full-page images. A checkpoint completed during that test with a 2.56 s sync phase. Contention also happened outside checkpoint boundaries. In the control repeat, pg_waldump attributed 151.9 MB to checkout outbox records and 146.3 MB to inventory outbox records out of 694.3 MB of WAL. Attribution uses each record's first block. The first trial's counter query failed and the JSON trial's audit overlapped the next setup, so their WAL deltas are omitted.

**Changes.** Deploy the relay that reconstructs headers before inventory migrations 20261227153500 and 20261227154000. Drain the outbox before changing its payload type. The reserve function uses a conditional update for unkeyed, unlimited batches that fit. Otherwise it delegates to the existing ordered allocator for partial allocation, limits and replays. The new path uses one stock snapshot for the batch, as before. JSON payloads avoid binary conversion on confirmation and relay. Payment dispatch combines successful callback acknowledgements with the next lease in a single transaction. Those IDs are excluded from the new lease. Failed deliveries retain their retry deadline. Batch consumers validate JSON directly against the registered model and retain single-event fallback.

The clean bulk run used 1.6% fewer WAL bytes per order than the control repeat. This is a small difference relative to checkpoint variance. The combined changes did not establish a throughput improvement at equal concurrency. Adding a 400 µs commit delay cut WAL writes to 15,500 but lowered settlement. We restored zero delay and kept fsync and synchronous commit enabled. The full-flow 3,000/s goal remains open.

To reproduce the counters in PostgreSQL 18, run `docker compose exec -T postgres sh -s -- snapshot < loadtest/wal.sh` before k6 and after reconciliation. Subtract the counters. Run `docker compose exec -T postgres sh -s -- pressure 165 < loadtest/wal.sh` concurrently for 400 ms samples of WAL waiters, inventory lock waiters, active sessions without a wait event and cumulative WAL write time. The original sampler omitted empty samples. Use `relations` with the two snapshot LSNs before WAL is recycled.
