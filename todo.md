# Blinkut delivery plan · IST

Check off verified work as it lands. Keep production evidence separate from local runs.

## Dec 22–23 · Foundation and Phase 1
- [x] Git, Docker, CI, auth, event registry, PostgreSQL outbox, inbox and Redpanda.
- [x] Inventory, evaluation hooks, TTL, contention and replay after sellout.
- [x] Checkout, signed delayed payments, compensation, duplicate requests and refunds.

## Dec 23 · Phase 2 · Measure and scale the Python backend
- [x] Capture local baseline, optimize checkout, compare identical workloads.
- [x] Catalog projection, version guards, cache invalidation, ETag, replay and inventory isolation.
- [x] Idempotent order and expiry notifications.
- [x] Rate limits, waiting room, backpressure, overload and recovery checks.
- [x] Gateway routing, CORS, TLS and deployment configuration.
- [x] OpenAPI and all event schemas.
- [x] Correlated logs, business metrics, RED dashboard and log search.
- [x] Docker k6 smoke, single SKU, checkout and festival runs with independent reconciliation.
- [x] Request VM details. User deferred Azure until after local completion.
- [ ] Once supplied, check budget, deploy, verify public TLS and benchmark from a separate host.

## Dec 24 · Phase 3 · Complete features after approval
- [x] Gemini via OpenAI SDK with read-only metric and log tools. Demonstrate an incident.
- [x] DLQ inspection and replay, kill a consumer and verify recovery.
- [x] Seed 500 stores, 20 products, 50,000 units. Nearest store and velocity suggestions.
- [x] Helm chart and render checks.
- [x] Next.js demo tested in desktop and mobile Chromium. Vercel build staged without a production alias.
- [ ] After Azure, promote the staged deployment and verify the public API and incognito walkthrough.

## Dec 25 · Integration and feature freeze
- [ ] Rehearse automated grader and interview. Profile CPU, database waits, broker lag and cache.
- [x] README setup, env, test logins, feature status and AI log.
- [ ] Add public deployment results to README and review architecture.

## Dec 26 · Test buffer
- [ ] Repeat burst, saturation, failure, soak, replay and reconciliation tests on deployment.
- [ ] Compare successful throughput, p95, errors, stock lag and cost. Fix measured bottlenecks.

## Dec 27 · Final buffer · submit before 23:59 IST
- [ ] Check profiling evidence before considering any Go port. Preserve enough time for parity checks and rollback.
- [ ] Clean setup, history and secrets scan, five days of real commits, public repo and live link.
- [ ] Confirm January 31 uptime plan. Prepare three-line summary and verify links before user submits.


## Runbook for the next thread

Use Docker Compose v2 from the repo root. The user will supply the Azure VM after local Phase 3. No VM has been provisioned or charged by this work. Confirm the spend ceiling against the remaining student credit through Jan 31. Point harshith-aiopen.duckdns.org at the VM and set PUBLIC_HOSTNAME and ALLOWED_ORIGINS in the VM's own ignored .env. Use fresh URL-safe passwords before initializing the volumes. Never copy local credentials or benchmark tokens into Git.

On a new Linux VM, from a clean checkout with .env ready, run the following. Keep secrets readable by container UID 10001. Docker Compose file-backed secrets preserve host permissions.

```sh
docker compose build checks
mkdir -p secrets
docker compose run --rm --no-deps -v "$PWD/secrets:/app/secrets" checks sh -ec 'umask 077; python scripts/gen_keys.py; chown 10001:10001 /app/secrets/*'
docker compose -f docker-compose.yml -f docker-compose.prod.yml config -q
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build --wait
docker compose exec -T postgres psql -U inventory -v ON_ERROR_STOP=1 < scripts/festival.sql
```

Local verification uses the existing ignored .env and secrets and the default Compose project.

```sh
docker compose up -d --build --wait
docker compose build checks
docker compose run --rm --no-deps checks pytest scripts/test_flow.py
docker compose run --rm --no-deps k6
docker compose run --rm --no-deps -e MODE=hammer -e N=500 k6
docker compose run --rm --no-deps -e MODE=checkout -e N=400 -e VUS=32 k6
docker compose run --rm --no-deps -e MODE=festival -e STORES=5 -e PRODUCTS=4 -e N=100 -e VUS=16 k6
```

Remote load generation only needs loadtest/sale.ts and Docker. From that second machine, run smoke first. Increase offered rate gradually, report dropped iterations, 429, sold-out and unexpected failures separately. Keep pre-reserve plus load duration below the 120-second hold. The full festival setup seeds 10,000 SKUs. Run it only on the intended evaluation environment.

```sh
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q -e BASE=https://harshith-aiopen.duckdns.org /tests/sale.ts
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q -e BASE=https://harshith-aiopen.duckdns.org -e MODE=checkout -e N=1000 -e RATE=100 -e VUS=64 /tests/sale.ts
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q -e BASE=https://harshith-aiopen.duckdns.org -e MODE=festival -e N=50000 -e VUS=256 /tests/sale.ts
```

Festival setup and rerun instructions are in ARCHITECTURE.md.

Verified synthetic DLQ restore, projection SIGKILL recovery, Helm render and real model response. VM requested.

## Vercel handoff

Project blinkut-aiopen has a protected first build at https://blinkut-aiopen-61oz19c7v-harshitharun09-3202s-projects.vercel.app staged with --prod --skip-domain. It targets https://harshith-aiopen.duckdns.org. No Azure VM yet. After TLS is live, check the Vercel project's production domain, set ALLOWED_ORIGINS to that exact origin and recreate gateway. Promote the staged build via the authenticated CLI from web, or deploy a newer build with NEXT_PUBLIC_API_BASE_URL set explicitly. Verify unauthenticated incognito access on the production alias before sharing it. Keep API credentials off Vercel.
