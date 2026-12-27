# Blinkut delivery plan · IST

Check off verified work as it lands. Keep production evidence separate from local runs.

## Dec 27 · Submission check against the screenshots

- [PostgreSQL write-pressure audit](ARCHITECTURE.md#postgresql-write-pressure) reconciled nine runs. All three longer runs matched catalog stock, sales and recipients. Report 2,008 paid/s including drain on the scheduled run. Keep 3,000/s open.

- [Full-flow verification](ARCHITECTURE.md#http-throughput-and-confirmed-orders) completed on OCI. Keep the failed paced run in the report. The six-second reservation call deadline reduced exposure to short stalls. Investigate checkpoint latency before raising concurrency.

- Latest live inventory run. [Reservation results](ARCHITECTURE.md#inventory-reservation-contention) cover the full hot-SKU reserve and checkout path. All 30,000 paid in the 500/s paced trial, with zero drops or shedding. Higher paced runs failed strict thresholds.

- M1–M3. Live contracts cover the six routes and 15 event schemas. Checked evaluation configuration, authenticating with seeded users, hold expiry, duplicate checkout, mixed quantities, signed payment validation and a 5,000-request race. The live benchmark uses zero simulated declines. Decline and timeout compensation were exercised separately in Docker.
- M4–M6. Stock projections, sales and notification recipients matched after drain. Waiting room and user limits passed. See [capacity and projection latency](ARCHITECTURE.md#public-capacity-checks) and [WAL measurements](ARCHITECTURE.md#wal-bytes-per-order). Sustained 3,000 confirmations/s remains unproven.
- M7. Checked Grafana health, injected three unauthorized requests and verified counters, correlated logs and the incident answer. G1 replay after an isolated consumer crash passed. G2 synthetic DLQ restore previously passed.
- Bonus. Live nearest-store lookup returned stock. Restock returned an empty list for the sampled store. Docker tests cover sales-based suggestions. Helm has only been linted and rendered.
- GitHub public, created Dec 22 after unlock, commits dated Dec 22–27. CI history scan passed on a71e400. Private Chromium checkout reached CONFIRMED on Vercel. Submit by Dec 27 at 23:59 IST. Links lock on submission. Migrate Jan 18–19 before OCI credits expire and keep both links available through Jan 31.

### Three-line submission draft

- Blinkut settled 144,000 orders at 2,178/s including drain with zero oversell in its best 160-client run.
- Go and Python services use PostgreSQL transactions, Redpanda outboxes and a cached catalog.
- Next I would isolate storage contention and improve hot-product reservations under sustained load.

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
- [x] Deploy to the user-provisioned OCI VM, verify public TLS and benchmark from a separate host.

## Dec 24 · Phase 3 · Complete features after approval
- [x] Gemini via OpenAI SDK with read-only metric and log tools. Demonstrate an incident.
- [x] DLQ inspection and replay, kill a consumer and verify recovery.
- [x] Seed 500 stores, 20 products, 50,000 units. Nearest store and velocity suggestions.
- [x] Helm chart and render checks.
- [x] Next.js demo tested in desktop and mobile Chromium. Vercel build staged without a production alias.
- [x] Promote Vercel and verify mobile checkout in a fresh browser context.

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

Use Docker Compose v2 from the repo root. OCI Mumbai is live through the planned January 18–19 cutover. The user's OCI credits expire Jan 20. Use the Azure student budget of $100 for the remaining period through Jan 31 after confirming cost and access. Do not create another VM without authorization. Point harshith-aiopen.duckdns.org at the VM and set PUBLIC_HOSTNAME and ALLOWED_ORIGINS in the VM's own ignored .env. Use fresh URL-safe passwords before initializing the volumes. Never copy local credentials or benchmark tokens into Git.

On a new Linux VM, from a clean checkout with .env ready, run the following. Keep secrets readable by container UID 10001. Docker Compose file-backed secrets preserve host permissions.

```sh
docker compose build checks
mkdir -p secrets
docker compose run --rm --no-deps -v "$PWD/secrets:/app/secrets" checks sh -ec 'umask 077; python scripts/gen_keys.py; chown 10001:10001 /app/secrets/*'
docker compose -f docker-compose.yml -f docker-compose.prod.yml config -q
docker compose build inventory-api checkout-api catalog-api notifier payment-mock ops-copilot
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-build --wait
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
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q -e BASE=https://harshith-aiopen.duckdns.org -e MODE=festival -e N=50000 -e VUS=128 /tests/sale.ts
```

Festival setup and rerun instructions are in ARCHITECTURE.md.

Verified synthetic DLQ restore, projection SIGKILL recovery, Helm render and real model response. VM deployed.

## Live deployment

https://blinkut-aiopen.vercel.app is a manual Vercel deployment from web with NEXT_PUBLIC_API_BASE_URL=https://harshith-aiopen.duckdns.org at build time. Git pushes do not deploy. Use Docker and the authenticated Vercel CLI for web changes.

SSH as ubuntu to the DuckDNS hostname, cd ~/blinkut and use sudo docker compose -f docker-compose.yml -f docker-compose.prod.yml for every lifecycle command. Avoid recreating volumes. Keep the ignored deployment credentials and signing files private. Verify the actual running images before redeploying.

Run these checks without simultaneous stress traffic.

```sh
docker compose run --rm --no-deps -e TEST_GATEWAY=https://harshith-aiopen.duckdns.org -e TEST_ORIGIN=https://blinkut-aiopen.vercel.app checks pytest -q scripts/test_flow.py
docker run --rm -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q -e BASE=https://harshith-aiopen.duckdns.org -e MODE=hammer -e N=500 -e VUS=80 /tests/sale.ts
```

For the January migration, provision Azure first and verify ingress. Pause purchases and drain pending callbacks, outboxes and consumers. Stop writers before taking a consistent backup of databases, broker state, Redis, Caddy data and keys. Transfer privately, restore the same Compose project on the new host and verify it before changing DuckDNS. Keep the old host read-only during propagation. Check TLS, checkout, metrics and the Vercel origin again. Roll back before reopening writes if verification fails. Avoid accepting purchases on both hosts.

## Reproduce the Dec 24 tests

Run the checkout, hammer and festival commands above separately. For a paced festival replace -e VUS=128 with -e VUS=64 -e RATE=125. Each run creates fresh SKUs. Retain the bench ID printed by k6 and the accepted count in its JSON. Wait for settlement before comparing the three ledgers. From the deployment directory run

```sh
docker compose exec -T postgres sh -s -- bench-1798121396237 47017 < loadtest/reconcile.sh
```

Use the new run's ID and count for any rerun. Check the printed inventory totals as well as the ID comparison. All public tests passed separately. The full 128-user test can temporarily delay checkout for anyone on the demo.

The paced run was bench-1798121805446 with 50000 accepted. To audit it, substitute those arguments in the command above. The checkout-only run was bench-1798121367210 with 1000 accepted.

## Dec 25 · checkout profiling

- [x] Compare Python batches, Go attachment and pool resets with the same 6,000 reservations and 64 concurrent users. See ARCHITECTURE.md. Run IDs in order were bench-1798137060785, bench-1798137578034, bench-1798137612613 and bench-1798137693351.
- [x] Test the 3,000/s target with RATE=3000 and VUS=128. Run bench-1798137794049 failed the arrival threshold. Separate generator drops from HTTP 429s.
- [x] Verify checkout ownership, concurrent replay, expiry, decline, late capture refund and metrics in Docker. CI runs the Go image build and tests.
- [ ] Before targeting 3,000 sustained payments/s, isolate the PostgreSQL cost of reservation, saga, outbox and read-model writes. Check pressure after attachment and before order creation. Run k6 separately from the app for capacity claims.

For the colocated diagnostic, run from the VM deployment directory.

```sh
ip=$(sudo docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' blinkut-gateway-1)
sudo docker run --rm --network blinkut_default --add-host harshith-aiopen.duckdns.org:$ip \
  -v "$PWD/loadtest:/tests:ro" grafana/k6:1.3.0 run -q \
  -e BASE=https://harshith-aiopen.duckdns.org -e MODE=checkout -e N=6000 -e VUS=64 /tests/sale.ts
```

Public rerun bench-1798137836983 on 0d50119 matched 50,000 reservations, captures and orders across 10,000 SKUs. Zero remaining holds or oversell. Overload run bench-1798137794049 matched 1,233 and released all 4,767 other units. Repeat the public comparison from a stable separate load host before drawing conclusions about the regression.

### Dec 25 · four checkout replicas

Use the colocated command above with VUS=64. Baseline bench-1798139287890, four replicas bench-1798139331130, saga bench-1798139559814, final bench-1798139729782 and repeat bench-1798139887431 all confirmed 6,000. For bench-1798139772349 use N=12000 RATE=300. For bench-1798139831381 use MODE=festival STORES=100 N=10000 with no RATE. Reconciliation matched 12,000 and 9,996 orders respectively. Do not run load tests concurrently.

### PostgreSQL and settlement reruns · Dec 25

- [x] Reproduced expiry-index scan after ANALYZE. Compared bench-1798192040344 and bench-1798194404843, then bench-1798194579622 and bench-1798194713605 after payment and worker changes. Each accepted 6,000.
- [x] Compared N=15000 RATE=500 VUS=64 before and after grouped consumers. Both bench-1798194443081 and bench-1798194813793 matched all orders and captures.
- [x] Bench-1798194876570 targeted N=6000 RATE=3000 VUS=256. Failed arrival threshold. Matched 1,939 confirmed and 4,061 available after expiry.
- [ ] 3,000 sustained checkout requests/s remains open. Separate the load generator before sizing hardware. Always report offered, attempted, accepted and confirmed counts.

For a quiet-period test, analyze reservations while the isolated benchmark workload has no active holds. Compare pg_stat_user_indexes.idx_tup_read for reservations_due and reservations_pkey before and after the run. Avoid resets of shared statistics.

Final 6,000-order burst bench-1798195095479. At N=22500 RATE=750 use bench-1798194977424 with 64 VUs and 22386 accepted, bench-1798195037011 with 128 VUs and 22406 accepted. Both missed the no-drop threshold. The next measurement should use a separate generator in the same region.

Dec 25 dedicated generator. Run the checkout command from the generator using the public BASE and mount "$PWD/sale.ts:/tests/sale.ts:ro". Burst bench-1798199420144 used N=6000 VUS=64. Paced bench-1798199447950 used N=22500 VUS=128 RATE=750. Stress bench-1798199510342 used N=6000 VUS=256 RATE=3000. Reconcile on the backend with 6000, 22256 and 2239 accepted respectively. Both paced runs dropped iterations.

Dec 25. Go admission deployed. Repeat external k6 after profiling PostgreSQL commit waits and settlement lag. The 3,000/s target remains open. See ARCHITECTURE.md for audited runs.

Dec 25 evening. Verified 96,000 unique pre-reserved checkouts with ledger reconciliation. Keep closed-loop throughput, paced arrivals and settlement separate. Revisit long-run worker bandwidth and catalog lag before extrapolating. Keep OCI-to-Azure migration and incognito checks on the release checklist.

Verified 108,000 checkouts over 31.63 s and a 5,000-attempt contention test for 500 units. Paced 3,200/s still dropped iterations. Improve steady-state payment and event drain before claiming sustained settlement.

Dec 26. Deployed HTTP probes and compared saga CPU placement on OCI. See [live settlement](ARCHITECTURE.md#live-settlement-comparison). Next measure a longer paced workload and profile the gateway and PostgreSQL during the same interval. Sustained 3,000 confirmations/s remains open.

Dec 26 profiling. The 108,000-order repeat confirmed all with zero oversell, at 2,318/s during arrivals and 2,013/s including drain. Both paced durations missed 3,000/s. Next isolate time in the single-SKU inventory consumer and measure checkpoint tail latency independently. See [all trials](ARCHITECTURE.md#postgresql-and-gateway-profiling).

Dec 27 IST. [Inventory confirmation and PostgreSQL writes](ARCHITECTURE.md#inventory-confirmation-and-postgresql-writes) deployed and reconciled. Next isolate WAL flushes per order under equal CPU shares. Keep both failed paced runs in the evidence. Verify the Jan migration backup includes checkout migration 20261226193000.

Dec 27 IST. [WAL results](ARCHITECTURE.md#queue-experiments) include all 11 completed tests. Fewer commits alone did not increase sustained confirmations. Next profile WAL generated per table and per transition, particularly order status indexes and outbox data. Use matched checkpoint windows. Keep 3,000 confirmed/s open.
