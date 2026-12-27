# Blinkut delivery plan · IST

Check off verified work as it lands. Keep production evidence separate from local runs.

## Dec 27 · Submission check against the screenshots

- [x] Compare the competition images with the API and review checklist. The local transcription is in `agent_temp/problem statement.md`.
- [x] Exercise the candidate in Docker on OCI. [Eleven rehearsals](loadtest/results/oci-rehearsal.json) include the unsuccessful settings. The final 216,000-order run reconciled with zero oversell and 3,141 paid/s including drain. Confirm separately on production.
- [x] Verify the online schema transfer on disposable data, including changed keys, deleted inbox records, a refused cutover and a successful retry. Forced decline, timeout refund and recovery passed.
- [x] Completed the online checkout transfer. Replayed an older paid order, verified all six public hooks, the six OpenAPI exports and 17 event schemas, and made a fresh private-browser purchase.
- [x] Public k6 sustained 3,200 offered purchases/s for two minutes. Every one of the 384,000 orders confirmed with zero drops, errors or oversell. [Production results](ARCHITECTURE.md#production-purchase-results) include the 5.04 s final drain, through which the average was 3,070 confirmed/s. Keep this separate from flash queue capacity.
- [x] At 64 clients the last-unit test granted exactly 500 holds from 5,000 calls. The remaining 4,500 got 409. The stock returned to 500 after TTL. FIFO waiting-room admission and Retry-After passed through both inventory paths.
- [x] Checked live Grafana, Prometheus, Loki and Gemini. Six invalid bearer tokens produced six 401 samples and three matching correlation IDs. Related controls include the historical isolated consumer restart and DLQ restore.
- [x] Exercised all 50,000 units across 10,000 flash SKUs. Verified mixed event batches, consumer death between SQL commit and offset storage, a fresh catalog rebuild and repeated replay of a stale dead letter. [Detailed results](ARCHITECTURE.md#500-store-festival) include a failed run with 14 rejected attempts.
- [x] Go flash admission passed the cross-service queue tests and all 50,000 festival purchases. The 90 s single-product repeat reached 3,174 fully paid/s including drain, with no drops or oversell.
- [x] Nearest-store selection reached CONFIRMED on Vercel. The live sales-velocity endpoint returned a replenishment suggestion on the depleted test SKU. Helm lint and render passed. Kubernetes deployment remains untested.
- [x] Final public verification passed eight flow checks and seven private checks. Grafana charts are public. The incident copilot uses guest sessions, with numeric evidence computed from the telemetry.
- [x] GitHub is public. The repo was created Dec 22 after unlock with commits dated Dec 22–27. CI scans history. The participant must review the final links and submit by Dec 27 at 23:59 IST. Links lock on submission.
- [ ] Plan Azure access with the owner, migrate Jan 18–19 before OCI credits expire and keep both URLs online through Jan 31.

### Three-line submission draft

Blinkut completed 384,000 purchases of one product at 3,070 confirmed orders/s including payment drain, with zero oversell.\
Go batches reservations and checkout. PostgreSQL commits stock and order together after signed payments. Redpanda feeds the catalog and notifications.\
Next I would isolate the database disk and partition independent stores so maintenance causes fewer stalls.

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
- [x] Exercise the automated API contract, profile the main services and document the interview trade-offs.
- [x] README setup, env, test logins, feature status and AI log.
- [x] Add public deployment results to README and review architecture.

## Dec 26 · Test buffer
- [x] Repeat burst, saturation, failure, soak, replay and reconciliation tests on deployment.
- [x] Compare throughput, p95, errors and projection delay on the same VM. No extra machines were provisioned.

## Dec 27 · Final buffer · submit before 23:59 IST
- [x] Check profiling evidence before considering any Go port. Preserve enough time for parity checks and rollback.
- [x] Clean setup, history and secrets scan, five days of real commits, public repo and live link.
- [x] Prepare three-line summary and verify links. The January migration still requires Azure access.


## Runbook for the next thread

Use Docker Compose v2 from the repo root. OCI uses the base file, `docker-compose.prod.yml` and `docker-compose.sockets.yml` together. Append the socket overlay on Linux when running one Go replica per role. OCI Mumbai is live through the planned January 18–19 cutover. The user's OCI credits expire Jan 20. Use the Azure student budget of $100 for the remaining period through Jan 31 after confirming cost and access. Do not create another VM without authorization. Point harshith-aiopen.duckdns.org at the VM and set PUBLIC_HOSTNAME and ALLOWED_ORIGINS in the VM's own ignored .env. Use fresh URL-safe passwords before initializing the volumes. Never copy local credentials or benchmark tokens into Git.

On a new Linux VM, from a clean checkout with .env ready, run the following. Keep secrets readable by container UID 10001. Docker Compose file-backed secrets preserve host permissions.

```sh
docker compose build checks
mkdir -p secrets
docker compose run --rm --no-deps -v "$PWD/secrets:/app/secrets" checks sh -ec 'umask 077; python scripts/gen_keys.py; chown 10001:10001 /app/secrets/*'
docker compose -f docker-compose.yml -f docker-compose.prod.yml config -q
docker compose build inventory-attach inventory-api checkout-api catalog-api notifier payment-mock ops-copilot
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
