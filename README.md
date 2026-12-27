# Blinkut Flash Sale

A flash sale across 500 Bengaluru stores with 50,000 units of 20 products. Try a [guest purchase](https://blinkut-aiopen.vercel.app), inspect the [inventory API](https://harshith-aiopen.duckdns.org/docs/inventory.json) or follow the [ten-minute architecture review](ARCHITECTURE.md#ten-minute-review).

**216,000 purchases on one SKU, 3,141 confirmed orders/s including payment drain, zero oversell.** This [OCI rehearsal](ARCHITECTURE.md#full-purchase-rehearsal) ran on the application VM through the public HTTPS gateway with a temporary routing header. The candidate had its own database and broker volumes. A separate VM ran k6. The public rollout is being verified.

## How it works

- **Inventory** batches simultaneous requests by store and product. A conditional PostgreSQL update allocates the group. If only part fits, the ordered allocator handles quantities and retries one at a time under the same row lock.
- **Checkout** commits a key binding, the attached reservation and a durable payment action together. A signed callback confirms the order and stock atomically. Declines and timeouts release stock and compensate captured payments.
- **Catalog and notifications** consume versioned stock snapshots from Redpanda. The transactional outbox records individual sales inside grouped confirmation events. A replay rebuilds the read model without charging buyers or sending duplicate notifications.
- **Spike protection** combines user and IP budgets, a FIFO waiting room for flash items and bounded per-SKU queues. Browsing uses a cached projection and stays independent of the inventory service.

[OpenAPI and event schemas](docs) · [Deployment results](loadtest/results) · [Reproduction scripts](loadtest) · [Delivery checklist](todo.md)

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

Use this sequence with new volumes. The earlier standalone checkout database needs the [online migration](ARCHITECTURE.md#upgrading-the-original-checkout-database) first. Production uses `-f docker-compose.yml -f docker-compose.prod.yml` and may also add `-f docker-compose.sockets.yml` on a single Linux host.

Open [the store](http://localhost:3000). Allow time for the initial projection. In PowerShell the seed command is `Get-Content scripts/festival.sql | docker compose exec -T postgres psql -U inventory -v ON_ERROR_STOP=1`.

## Walkthrough and test access

1. No shopper password is needed. Buy creates a guest with POST /api/auth/demo-login. For API testing send `{"name":"Reviewer"}` and use the returned token as a bearer token. [OpenAPI](docs/inventory.json) and [event schemas](docs/events.json) are committed.
2. At BLR-001 search for Soan Papdi. Choose Nearby, find the closest branch and confirm the purchase. The selected store still has to grant the reservation. Payment is simulated.
3. Open Operations for restock suggestions. An operator can enter the local OPS_API_KEY to ask why checkout errors spiked at a given HH:MM in IST. [Grafana](http://localhost:8088/grafana/) uses admin and the configured GRAFANA_ADMIN_PASSWORD.
4. Run `docker compose run --rm --no-deps checks pytest scripts/test_flow.py` for the contention, TTL and checkout checks. See [the runbook](todo.md#runbook-for-the-next-thread) for k6 and [recovery](ARCHITECTURE.md#incident-analysis-and-recovery) for the consumer kill and dead-letter drill.

## Status and AI use

Go and Python services, PostgreSQL outboxes, Redpanda consumers, Redis admission, the Next.js storefront, monitoring and Gemini analysis have been exercised locally. Helm has been linted and rendered only. The [delivery checklist](todo.md) separates local results from deployment work.

| Stage | AI assistance | Verification |
| --- | --- | --- |
| Full purchase | Codex and subagents helped implement shared transactions, grouped events, migration checks and callback retries. | [Rehearsal data](loadtest/results/oci-rehearsal.json), SQL rollback checks and signed success, decline and refund tests. |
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
