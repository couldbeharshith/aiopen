# Blinkut Flash Sale

A festival drop of 50,000 units across 500 Bengaluru stores. Shoppers can browse 20 products, reserve one, pay through a mock provider and watch the order settle.

**Best full-flow run on one 4-OCPU VM** · 144,000 orders paid with zero oversell. At 160 clients the API served 4,759 HTTP requests/s for 60.5 seconds across reserve and checkout. PostgreSQL confirmed 2,271 orders/s during arrivals and 2,178/s including payment drain. Repeats settled 1,491–2,056/s with some shedding. [Seven public trials and limitations](ARCHITECTURE.md#http-throughput-and-confirmed-orders).

**Latest scheduled test** · At a target of 3,000 journeys/s, k6 issued 143,724 of 180,000 planned attempts. The API shed 96. All 143,628 accepted orders paid, averaging 2,008/s including drain with zero oversell. [WAL profiles and all nine trials](ARCHITECTURE.md#postgresql-write-pressure).

**Reserve plus checkout on one SKU.** At 500 scheduled orders/s for a minute all 30,000 paid, with 18 ms p95 for both calls together. With 128 concurrent clients, 60,000 paid in 35.18 seconds including drain. Both passed without shedding or oversell. At 3,000 scheduled/s the load generator dropped iterations and the API shed 130 requests. [Reservation benchmarks](ARCHITECTURE.md#inventory-reservation-contention).

**Live payment settlement.** With 96,000 pre-reserved orders and 120 clients, public HTTPS checkout accepted 3,176/s, confirmed 2,871/s during arrivals and settled 2,604/s including drain. At 144 clients overall throughput fell to 1,778/s. All eight trials reconciled with zero oversell. Sustained 3,000 confirmations/s remains open. [Measurements and trade-offs](ARCHITECTURE.md#wal-bytes-per-order).

**Start with the [ten-minute architecture review](ARCHITECTURE.md#ten-minute-review)** for the inventory race, saga, diagram, data model and measurements. [Live store](https://blinkut-aiopen.vercel.app) · [Inventory API](https://harshith-aiopen.duckdns.org/docs/inventory.json) · [Events](https://harshith-aiopen.duckdns.org/docs/events.json)

**3,415 accepted checkouts/s over 31.63 seconds** on one 4-OCPU OCI VM. External k6 sent 108,000 unique pre-reserved checkouts over HTTPS with 80 concurrent clients. p95 was 32.7 ms. After asynchronous settlement, all 108,000 captures matched inventory and orders with zero oversell. A separate paced run accepted 3,035/s and missed its 3,200/s arrival target. [k6 summary](loadtest/results/oci-checkout-108000.json) · [Reproduction and limits](ARCHITECTURE.md#checkout-and-settlement-on-oci)

**Earlier checkout profiling · 25 Dec IST.** On the same VM, k6 measured 291 → 1,005–1,010 accepted checkouts/s at 64 VUs with pre-reserved stock. A subsequent 30-second run at 500/s confirmed all 15,000 after drain, with 21.5 ms checkout p95. [PostgreSQL and settlement results](ARCHITECTURE.md#postgresql-and-payment-settlement--dec-25-ist). [Replica and saga benchmarks](ARCHITECTURE.md#checkout-concurrency--dec-25-ist). [Python and Go comparison](ARCHITECTURE.md#checkout-hot-path--dec-25-ist). Existing installations should set `INVENTORY_INTERNAL_URL=http://inventory-attach:8000` in .env and rebuild Compose. Docker builds and tests Go automatically.

[Public festival rerun · 25 Dec IST](loadtest/results/oci-festival-go.json) averaged **77.0 accepted purchases/s** with 128 VUs, down from 213.32/s. All 50,000 orders confirmed with zero shedding, errors or oversell. The separate 3,000/s checkout arrival test failed its target.

## Live load tests · 24 Dec

k6 ran outside OCI against the public HTTPS API in Mumbai. The server has 4 AMD OCPUs (8 vCPUs), 16 GB RAM and a 100 GB boot volume. [Reproduction commands](todo.md#reproduce-the-dec-24-tests) and [raw summaries](loadtest/results) are included.

| Workload | Attempted/s | Accepted | p95 | Unexpected errors | Oversold |
| --- | ---: | ---: | ---: | ---: | ---: |
| Single SKU, 50 units | 446.83 | 50 / 500 | 96 ms | 0% | 0 |
| Pre-reserved checkout | 99.84 | 1,000 / 1,000 | 109 ms | 0% | 0 |
| Festival, paced over 400 seconds | 124.98 | 50,000 / 50,000 | 56 ms | 0% | 0 |
| Festival, 128 concurrent users | 213.32 | 47,017 / 50,000 | 1,474 ms | 0% | 0 |

Throughput counts purchase attempts during the active scenario, excluding seeding and settlement. p95 measures the last HTTP operation per attempt. Festival attempts also fetch a listing and reserve stock. The burst returned **2,983 HTTP 429s** with Retry-After. The single-SKU run returned 450 expected sold-out responses. These outcomes are counted separately from unexpected errors. Catalog p95 was 43 ms paced and 79 ms during the burst. The paced run confirmed every order with no shedding or dropped iterations. All 47,017 accepted orders eventually confirmed. The [settlement notes](ARCHITECTURE.md#what-failed-first-under-load) explain why k6 initially counted fewer confirmations. These runs do not establish 3,000 checkout requests per second.

## Run locally

Use Docker with Compose v2. Copy [.env.example](.env.example) to `.env` on a fresh checkout. Replace every change-me value and set OPS_API_KEY with independent URL-safe random strings. Keep EVAL_ENABLED=true for the test suite. The webhook value is the competition's public mock fixture. For model summaries, supply LLM_API_KEY and set LLM_BASE_URL and LLM_MODEL to the provider's OpenAI-compatible endpoint and model. Without a provider the incident endpoint returns telemetry.

From the repository root in a POSIX shell, run

```sh
docker compose build checks
mkdir -p secrets
docker compose run --rm --no-deps -v "$PWD/secrets:/app/secrets" checks sh -ec 'umask 077; python scripts/gen_keys.py; chown 10001:10001 /app/secrets/*'
docker compose build inventory-attach inventory-api checkout-api catalog-api notifier payment-mock ops-copilot
docker compose up -d --no-build --wait
docker compose exec -T postgres psql -U inventory -v ON_ERROR_STOP=1 < scripts/festival.sql
docker build -t blinkut/web:local web
docker run --rm -p 127.0.0.1:3000:3000 blinkut/web:local
```

Open [the store](http://localhost:3000). Allow time for the initial projection. In PowerShell the seed command is `Get-Content scripts/festival.sql | docker compose exec -T postgres psql -U inventory -v ON_ERROR_STOP=1`.

## Walkthrough and test access

1. No shopper password is needed. Buy creates a guest with POST /api/auth/demo-login. For API testing send `{"name":"Reviewer"}` and use the returned token as a bearer token. [OpenAPI](docs/inventory.json) and [event schemas](docs/events.json) are committed.
2. At BLR-001 search for Soan Papdi. Choose Nearby, find the closest branch and confirm the purchase. The selected store still has to grant the reservation. Payment is simulated.
3. Open Operations for restock suggestions. An operator can enter the local OPS_API_KEY to ask why checkout errors spiked at a given HH:MM in IST. [Grafana](http://localhost:8088/grafana/) uses admin and the configured GRAFANA_ADMIN_PASSWORD.
4. Run `docker compose run --rm --no-deps checks pytest scripts/test_flow.py` for the contention, TTL and checkout checks. See [the runbook](todo.md#runbook-for-the-next-thread) for k6 and [recovery](ARCHITECTURE.md#incident-analysis-and-recovery) for the consumer kill and dead-letter drill.

## Status and AI use

Python services, PostgreSQL outboxes, Redpanda consumers, Redis admission, the Next.js storefront, monitoring and Gemini analysis have been exercised locally. Helm has been linted and rendered only. The [delivery checklist](todo.md) separates local results from deployment work.

| Stage | AI assistance | Verification |
| --- | --- | --- |
| Reservation contention | Codex profiled hot-row waits and moved ordinary reservations to a shared Go queue. | [Thirteen OCI trials](loadtest/results/oci-reservations.json), concurrent keyed retries, mixed quantities and waiting-room tests. |
| WAL and observability | Codex profiled index writes, changed order ID locality and header storage, and instrumented Go requests. | [Eight OCI runs](loadtest/results/oci-wal-bytes.json), Docker regressions, injected HTTP failures and live incident analysis. |
| Foundation and checkout | Coding agents helped scaffold services, implement SQL transitions and the payment saga. | Docker races, duplicate requests, decline and refund tests |
| Load and recovery | Codex helped optimize batching, build k6 scenarios and test failure recovery. | Stock reconciliation, cache checks and consumer restart |
| Festival demo | Codex helped build the UI, projections, Helm and incident tools. Gemini summarizes aggregate telemetry on demand. | Browser checkout and injected authentication errors |
| Hot SKU | Codex optimized confirmation headers and gateway routing and separated HTTP and order counts. | [k6, ledger and projection checks](loadtest/results/oci-http.json) |
| Write pressure | Codex tested bulk SQL, grouped payment writes and direct event validation. | [WAL and settlement results](loadtest/results/oci-write-pressure.json) |
| WAL and commit profiling | Codex tested checkout queues and fixed a race in settlement measurement. | [11 OCI runs](ARCHITECTURE.md#queue-experiments), recovery checks and extended reconciliation. |
| Inventory and WAL profiling | Codex evaluated an external optimization guide, revised confirmation SQL and added stricter audits. | Rollback probes, Docker regressions and [public k6 runs](loadtest/results/oci-inventory-confirmation.json). |
| OCI throughput round 2 | An AI engineering swarm proposed and implemented isolated candidates, prepared k6 tooling, and analyzed PostgreSQL and Go paths. | Separate OCI API/generator runs, ledger checks, rejected experiments and limitations in [the round-2 report](ARCHITECTURE.md#round-2-isolated-oci-checkout-throughput). |

AI is outside the stock and payment decision paths. The application uses mock payments and evaluation endpoints for the competition.

**Go checkout update, Dec 25.** Public HTTPS k6 with pre-reserved stock reached 2,672 accepted/s over 4,500 orders and 2,410/s over 12,000. Both reconciled with zero oversell. The 3,000/s arrival test missed its threshold. [Method and run IDs](ARCHITECTURE.md#go-checkout-admission-on-oci).
