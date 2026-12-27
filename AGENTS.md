# Blinkut Flash Sale

The hiring challenge rewards zero oversell, sustained checkout throughput and a catalog that tracks stock within seconds. Keep the review path short. Prefer direct SQL, small typed modules and comments explaining races. ARCHITECTURE.md describes the system and records each completed task in the same commit.

## New thread handoff

Dec 27 [PostgreSQL write pressure](ARCHITECTURE.md#postgresql-write-pressure). OCI applied inventory 20261227153500 and 20261227154000. Ensure the header-aware relay is live and outbox drained before migrating. Keep commit_delay=0. Rebuild inventory-worker, checkout-worker, catalog-projector, notifier and payment-mock after common consumer changes. Run scripts/check_confirmations.py inside inventory-worker. The rollback probe checks both created and confirmed headers. The scheduled 3,000/s trial settled 2,008/s with 96 rejections. Retry settlement.sh after drain if inventory finished before checkout. See loadtest/wal.sh snapshot and pressure modes.

Dec 27 [HTTP and paid throughput](ARCHITECTURE.md#http-throughput-and-confirmed-orders). OCI runs the compact inventory confirmation writer. Verify delivery_headers in both inventory worker and relay images before rollout and drain the outbox before downgrading readers. Recreate both Go roles for cache changes. INGRESS_RESERVE_TIMEOUT_MS covers dispatched batches only. Use MODE=smoke STRICT=1 and report active_http_rps separately from PostgreSQL confirmations. The 4,759 HTTP/s trial settled 2,178 orders/s including drain. Repeats varied. Never promise 4k paid/s.

Dec 27 inventory pass. See [reservation contention](ARCHITECTURE.md#inventory-reservation-contention). The same Go image serves two roles. Build inventory-attach and recreate inventory-attach, checkout-ingress and gateway when changing reservation routing. In Compose, RESERVE_ENABLED enables the inventory listener and RESERVE_QUEUE_BUDGET_MS controls queue expiry. Keep Python inventory-api running for cold keys, flash admission, compatibility and tracing. Both use inventory.reserve_batch. Public k6 smoke passed at 500/s for 60 s. The 3,000/s test missed the target. Do not compare pre-reserved checkout runs directly with these results.

Dec 27 verification. Use [the public capacity checks](ARCHITECTURE.md#public-capacity-checks) to distinguish one-SKU reserve plus checkout from pre-reserved admission. Strict k6 thresholds include unissued iterations. A full browser purchase passed in a fresh private Chromium context. Run crash tests with an isolated consumer group and disposable projection database. Do not disturb the live projector.

Test services/ops_copilot/tests/test_incident.py alongside live ops checks. The logs-only fallback must handle missing Prometheus windows.

**Dec 27 live checkpoint.** Start with [WAL bytes per order](ARCHITECTURE.md#wal-bytes-per-order). All eight trials reconciled. At 120 clients the live system confirmed 2,871/s during arrivals and 2,604/s with drain. At 144 clients WAL writes stalled and overall throughput fell to 1,778/s. Profile disk, checkpoint and Redpanda contention together. Retain synchronous durability. The warm interval alone exceeded 3,000/s on the 96k run.

Preserve the reservation-time UUIDv8 cutover in Go and Python even on rollback. Deploy the header-aware relay before compact producers. Apply migration 20261226203000 for new order pages. The following isolated checkpoint is historical.

**Dec 26 gateway and WAL update.** [All trials](ARCHITECTURE.md#postgresql-and-gateway-profiling). Production Caddy offers HTTP/1.1 and HTTP/3. OCI recycles 8 GB of WAL, retains open_datasync, fsync and synchronous commits. The live ALTER SYSTEM values for min_wal_size, backend_flush_after and checkpoint_flush_after mirror the deployment and should be reset before changing those settings. Production Go ingress uses INGRESS_ATTACH_TIMEOUT_MS. Keep the 96-event consumer limit. One checkpoint caused 14 ambiguous commits, so compare successful HTTP count and ledger count separately. Never infer sustained capacity from the five-second peak. The 3,000 confirmed/s goal remains open.

**Dec 26 OCI checkpoint.** [Live comparison](ARCHITECTURE.md#live-settlement-comparison). HTTP probes deployed. OCI uses SETTLEMENT_CPUS=0-7 and WORKER_CPUS=6-7 with two checkout API replicas. Verify topology before migrating. The two 60k bursts on this setting settled 1,817–2,044/s including drain. Target 3,000+ unique fully confirmed orders per second with zero oversell. Report admitted, confirmed-during-load and drain-inclusive rates separately. Use the designated API and k6 VMs for comparable measurements.

Start with [the settlement measurement plan](ARCHITECTURE.md#settlement-measurement-plan). The 3,415/s result measures checkout acceptance. The recorded final count proves eventual reconciliation but gives no sustained confirmation rate. Establish the baseline before tuning. Preserve signed callbacks, idempotency, compensation, synchronous commits and transactional outboxes. Record the worker CPU allocation and compare admission, confirmation, backlog and drain time together.

Read this file and ARCHITECTURE.md first, then inspect Git history and status excluding temp/. The user explicitly authorized Python, Docker-only execution, focused tests, simplifying the existing plan and meaningful commits and pushes to origin/main. Phases 1–3 deployed Dec 24 on OCI Mumbai and Vercel. See todo.md for login and migration notes. Read todo.md for progress. Keep Python and measure before and after changes. Stop after Phase 3 and deployment verification. Do not automatically start another phase based on dates. The user wants a clean, high-performance project a hiring judge can navigate in ten minutes.

- As of Dec 23, pushed e85569e (inventory) and e7d8ab8 (payments). Docker reproduced the last-unit 409 bug before the fix. Last-unit replay, 80 requests for 17 units, and the HMAC raw-byte and timestamp test passed locally. Local measurements are in ARCHITECTURE.md. Public k6 results are in loadtest/results.
- Local .env already exists with independent random credentials and one Gemini key. Keep it and secrets/ private. User permits editing .env. Never mount the whole .env in a service. Use LLM_API_KEY, LLM_BASE_URL and LLM_MODEL via the OpenAI Python client for incident analysis. Do not call the LLM for checkout.
- Leave unrelated edits alone, especially migrations/.gitkeep. Inventory SQL and batcher live in services/inventory. Payment callback and cancel logic live in services/payment_mock/src/payment_mock/api/main.py. Shared signing lives in libs/common/src/common/webhooks.py. Real Compose regression checks live in scripts/test_flow.py.
- OCI E5.Flex is live. Vercel project blinkut-aiopen was promoted. See todo.md. Reserve Dec 26 and 27 for refinement. The repo was private when inspected. Verify actual remote state before release.

## Scope and acceptance

- Phase 1 (Dec 23, built). Real PostgreSQL contention must never grant more than seeded stock. Retries must replay successful reservations even after sellout. Complete the authenticated checkout, durable mock payment and signed webhook flow. Prove success, decline, timeout, duplicate delivery and compensation in Docker. Stop for review.
- Phase 2 (Dec 23, deployed). Catalog projection, caching, replay, notifications, limits, waiting room, backpressure, gateway, contracts, RED dashboard and a first deployment benchmark. Ask before provisioning Azure. Budget is USD 100 through January 31. Host is harshith-aiopen.duckdns.org.
- Phase 3 (Dec 24, deployed). Gemini Flash through the OpenAI SDK, DLQ replay, consumer recovery, nearest store, velocity suggestions, Helm and Next.js demo on Vercel. Demonstrate 500 stores, 20 products and 50,000 units.
- Dec 25. Integration, interviews and early profiling. Dec 26–27 are buffers for testing and a Go port only if CPU profiling justifies it. Reconcile real k6 results, fix defects, review secrets and public links, finish README (setup, env, demo login, feature status, AI usage), verify incognito access. Participant dashboard submission cutoff: Dec 27 at 23:59 IST; the earlier public rules differ, so check the participant dashboard before submission. Keep the deployment live through Jan 31.

## Working agreement

- Use Docker for execution, including tests and checks. Use uv for Python 3.13, Bun and TypeScript for web. No unrequested large assets or model downloads.
- Tests and meaningful commits and pushes to origin/main are authorized for this work. Stage by name. Keep messages under 15 words. Update this file and ARCHITECTURE.md with each milestone. Never publish the repo or submit on the user's behalf without approval.
- Never access temp/. Use gitignored agent_temp/ for scratch, then clean up. Keep .kiro/ local. The old plan there is superseded. Preserve unrelated user edits.
- Secrets stay in ignored .env and secrets/. Keep .env.example synchronized. Only the mandated public webhook test secret whsec_aiopen_r2_test belongs in Git. Never print expanded Compose configuration or credentials.
- Build shared images once per service as in README, then docker compose up -d --no-build --wait after configuring .env and generating keys. Build tooling with docker compose build checks. Run docker compose run --rm --no-deps checks pytest scripts/test_flow.py against the local stack with EVAL_ENABLED=true. It creates isolated test SKUs.
- Inventory API and worker are built. The worker and API share a Docker build. The sold-out shortcut only handles unkeyed requests. Payment Mock persists each intent and callback deadline. Cancellation refunds a capture or leaves a tombstone. Checkout API, saga and worker live in services/checkout/src/checkout/{api/main.py,saga.py,worker/main.py}. Shared worker supervision lives in libs/common/src/common/worker.py.
- Verified locally with six concurrent checkout requests using two keys for one reservation. Exactly one order and one payment intent. The signed callback confirmed stock. Forced decline released the hold. A three-second payment window with a 30-second callback delay refunded the capture. Defaults restored. Gateway runs at http://127.0.0.1:8088. Tests run inside the network.
- Repeat compensation tests locally by temporarily overriding DECLINE_RATE=1 on payment-mock for EXPECTED_ORDER=FAILED, or PAYMENT_WINDOW_S=3 on inventory-attach and inventory-api and WEBHOOK_MIN_DELAY_S=WEBHOOK_MAX_DELAY_S=30 on payment-mock for EXPECTED_ORDER=REFUNDED. Recreate affected services with docker compose up -d --no-deps --wait. Pass the expected outcome using docker compose run --rm --no-deps -e EXPECTED_ORDER=FAILED checks pytest scripts/test_flow.py -k checkout. Always restore the original service environment afterward.
- The Gitleaks exception for f68dda07 matches only a specific Python type annotation in inventory/api/runtime.py. Do not broaden it. The CI suite checks libraries, builds and history. Run the full Docker flow separately (the TTL case takes two minutes).

## Contracts and invariants

- Preserve GET /api/stores/:storeId/products, POST /api/cart/reserve, POST /api/checkout (Idempotency-Key), POST /api/payments/webhook, GET /api/orders/:id and flag-gated POST /api/eval/setup. Keep grader payloads and 409 sold-out / 429 Retry-After behavior. Document every event.
- FastAPI via common.app, pure ASGI, common.auth, RFC 9457 ProblemError, asyncpg via common.db. Use integer paise, timestamptz, UUIDv7 and deterministic order_id_for(reservation_id). Lock reservations before sorted SKU rows.
- PostgreSQL per-service databases. Store mutations and outbox records together. No direct broker writes in handlers. Consumers claim inbox entries inside their transaction and store offsets after commit. Keep common.events and deploy/redpanda/topics-init.sh aligned.
- The six packages live in services/. Shared helpers live in libs/common. Migrations use dbmate. Only checkout calls inventory attach and payment synchronously. The provider sends delayed signed callbacks. All other cross-service updates use Redpanda.

## Phase 2 implementation notes

- P2.1. Local k6 checkout comparison in ARCHITECTURE.md. Use loadtest/sale.ts inside Docker.

- P2.2. Catalog caches PostgreSQL results in process. Replay with docker compose exec catalog-projector python -m catalog.replay. Fresh rebuild and paused inventory verified.

- P2.3. Rate and flash tests preconnect sockets before the burst. Verify Retry-After and X-Queue-Position.

- P2.4. Local gateway http://127.0.0.1:8088. Regenerate docs with docker compose run --rm --no-deps checks python scripts/export_contracts.py. OCI uses the production overlay.

- P2.5. Grafana at /grafana/ uses admin and GRAFANA_ADMIN_PASSWORD. Test monitoring via scripts/test_flow.py.

- P2.6. Read todo.md for Docker checks and VM rollout. Local throughputs are diagnostic only. Run fault tests separately from expiry because they recreate inventory-api. Azure is the planned January migration target.

Phase 3. Use scripts/festival.sql on inventory once migrations and catalog-projector are running. Re-run catalog.replay on upgrades for historical store locations.

Phase 3 backend. Ops endpoint uses an operator bearer token. Keep the CLI inside Docker. Vercel CLI login verified through its Windows Data folder. Recheck Azure access before rollout.

Dec 24 verification. Docker passed 12 non-integration tests, 9 Compose flows, Ruff and Pyright. Local web at http://localhost:3000 uses the Docker image blinkut/web:local. Vercel CLI auth directory is %APPDATA%/com.vercel.cli/Data. Use Docker and never add generated .env.local or .vercel to Git.

Dec 24 live handoff. OCI E5.Flex, 4 OCPUs, 16 GB, Ubuntu 24.04 in Mumbai. SSH as ubuntu using the private key in the user's OCI key directory. ~/blinkut is a release archive, not a Git checkout. The ignored secrets/oci.env is a sensitive local backup of the deployment environment. Keep that file out of containers. Run the public tests in todo.md independently of load. OCI credits expire Jan 20. Plan Azure migration Jan 18–19, preserve DuckDNS and Vercel addresses, keep the service available through Jan 31.

Public regression tests passed in separate runs, including expiry. OCI k6 results and commands are in README and todo.md. The 128-user run shed 2,983 requests. The 125/s festival confirmed all 50,000 with no oversell. Avoid rerunning high concurrency while judges use the site.

Performance pass on Dec 24. Checkout and payment use aiohttp with explicit response lifetimes and bounded timeouts. OCI tags preperf preserve the baseline. The Go attachment path is now deployed. See ARCHITECTURE.md for methods and limitations.

Dec 25 IST. Go 1.27.5 installed on Windows. Still build and test via Docker. services/attach is the private inventory attachment endpoint, built with go test in its Dockerfile. Set INVENTORY_INTERNAL_URL=http://inventory-attach:8000 in existing environments. Point back to http://inventory-api:8000 and recreate checkout-api for Python fallback. Keep the two hold windows identical. The checkout, inventory and catalog request pools must stay free of session state. Worker and projector pools also use stateless resets. Outbox relay advisory locks belong on dedicated connections only. Payment batches use per-order amounts and correlations. Never equate checkout acceptance with settled throughput.

OCI verification for 0d50119. Public festival completed all 50,000 at 77/s, slower than the original public run. All extended holds from the failed arrival-rate test expired. Check todo.md for audit IDs. Keep public and colocated results separate.

Dec 25 follow-up. Use OCI for Docker builds and k6. Keep the laptop load light. Four checkout API replicas, checkout worker pools capped at 12 and catalog pools at 10 per process. uv excludes services/attach. Confirm saga version and outbox guards when changing the CTEs. Reconcile using loadtest/reconcile.sh.

Dec 25 settlement pass. Apply inventory migration 20261225000100 with dbmate before benchmarking. Keep the primary-key lock independent of expiry predicates. Signed callback arrays and ordered partition groups retain single-event fallback. On reboot check Prometheus is running as well as API readiness. Keep saga and consumer retry tests in Docker. See the PostgreSQL section in ARCHITECTURE.md for the 3,000/s shortfall.

Dedicated OCI k6 host verified Dec 25. Docker and grafana/k6:1.3.0 are installed. Only sale.ts is needed on the generator. Use the public hostname without a Docker hostname override. Keep load off the laptop. Check todo.md for run IDs and reconcile on the backend.

Dec 25 public checkout. Build inventory-attach once for both Go roles, recreate checkout-ingress and inventory-attach together. Caddy sends authenticated checkout POSTs to ingress. Python handles lookups, webhooks, workers and the fallback. Recreate gateway and prometheus when replacing bind-mounted configs and check checkout_ingress_requests_total. Use a separate k6 VM. Count only unique accepted orders and audit again after expired holds drain.

Dec 25 evening. Benchmark via Docker k6 on the load VM. See ARCHITECTURE.md for CPU topology, admission vs settlement, setup retries and run IDs. Public 96,000 run reconciled at 3,449 accepted/s on 80 clients. Recheck CPU numbering before setting WORKER_CPUS on a different machine. Never turn off synchronous commit. Go inventory batch endpoint is internal only. Keep the 64-item signed callback contract. Run the mixed quantity test and verify the ledger after drain. Roll out common Kafka changes by rebuilding both worker images.

Latest audited run bench-1798212189590. N=108000, VUS=80, RATE=0, 3415/s for 31.63 s at 32.68 ms p95. The 3200 arrival run accepted 3035/s with dropped iterations. Read ARCHITECTURE.md before quoting throughput.

Dec 25 local settlement work: notifier event writes are grouped, and catalog
stock snapshots are coalesced only in batches without explicit flash changes.
Retain per-event sales, version ordering, signed payment callbacks, synchronous
commits and durable outboxes. See ARCHITECTURE.md for measured local A/B results
and reverted experiments. Never equate checkout admission with settlement.

Dec 25 OCI review. User approved review and conditional deployment of the local changes. The catalog and notifier batches passed review and public regressions and are deployed. The best candidate accepted 3,453/s, but full confirmation throughput was 1,310–1,500/s compared with 1,549/s before deployment. All three 60k runs reconciled with zero oversell. PostgreSQL commit timestamp tracking is enabled on OCI for measurement. See loadtest/results/oci-settlement-review.json. The separate 3,000 confirmed/s target remains open.

### Round 2 operational notes

**Retain the lighter HTTP health probes.** They remove repeated Python interpreter startup across replicas without skipping dependency checks or changing probe schedules. With 60,000 pre-reserved checkouts at 80 concurrent clients, the first original-to-probes pair was 2,756 → 2,796 accepted/s (+1.5%), 496 → 609 confirmed/s during arrivals, and 1,023 → 1,350 settled/s including drain (+32.0%); checkout p95 53.8 → 53.6 ms. With fresh volumes the replicate was 2,721 → 2,761 accepted/s (+1.5%), 414 → 604 confirmed/s during arrivals, and 1,008 → 1,270 settled/s including drain (+26.0%); checkout p95 59.5 → 53.6 ms. The four runs admitted and reconciled every order, with zero oversell.

**Separate 160-client burst:** 3,096 → 3,033 accepted/s (-2.0%), 312 → 495 confirmed/s during arrivals, and 1,019 → 1,167 settled/s including drain (+14.5%); checkout p95 101.3 → 103.2 ms using the same shared-fixture generator. All admitted orders reconciled against reservations and captured amounts. The retained configuration exceeds 3,000 accepted/s on this short 160-client test but not on the 80-client test; its admission speed is slightly below the original at 160 clients. The highest rate in this table is an isolated burst result, not an increase over the earlier public deployment's acceptance record and not proof of 3,000 confirmed orders/s. During the one-minute, 1,000/s shared-generator trial on the retained probes, 978/s were admitted, 929/s confirmed during load, 1298 arrivals were never issued and the remaining confirmations took 5.1 s to complete.

**CPU placement trades ingress for settlement.** On this host CPU IDs 6 and 7 are SMT siblings; 4 and 6 are from different physical cores. With the four saga services on the latter pair, the initial/replicate settlement rates were 1,513/1,524/s, with 2,468/2,480/s admitted. Only an **opt-in** production-overlay setting, `SETTLEMENT_CPUS`, is provided. An unset value continues to inherit `WORKER_CPUS`; projector/notifier placement and CPU shares are unchanged. Do not copy CPU IDs to a host with a different physical topology.

**Not shipped:** set-wise inventory/outbox writes, a set-wise idempotency bind, a typed Go JSON envelope and a two-thread Go cap failed to beat the probe-only arm. The Go cap also produced 17 failed HTTP attempts. The generated-deadline/index experiment enabled PostgreSQL HOT updates and passed the disposable migration/rollback check, but a clean comparison did not establish an incremental gain worth rewriting the orders table and coordinating a worker rollout. Keep the current schema, sync durability, delayed signed payments and full replay logic. On the clean control, sampled admission CPU averaged 1.34 logical cores for PostgreSQL, 0.90 for the existing Go checkout ingress and 0.77 for the gateway. A language change alone would not remove those durable writes or the deferred payment/stock work. No Rust, Cython or extra Go service was substituted without evidence.

Preserve the official request/response, signature, compensation, replay, catalog, waiting-room and backpressure semantics. Never publish auth tokens, raw k6 setup data, expanded Compose files or signing keys. Use synthetic run IDs and verify captures, reservations, stock and final PostgreSQL commits before accepting a result.

Dec 27 IST. [Inventory and WAL pass](ARCHITECTURE.md#inventory-confirmation-and-postgresql-writes) deployed on OCI. Preserve ID-only reservation lookup before status checks and the ordered per-event snapshots. Apply checkout migration 20261226193000 on upgrades with the outbox drained and refresh checkout connections. OCI uses WORKER_CPUS=0-7 and SETTLEMENT_CPUS=0-7 with equal application shares. PostgreSQL commit_delay reset to 0, synchronous_commit on. Use STRICT=1 with checkout k6 and CHECK_PROJECTIONS=1 in the postgres reconciliation container after expiry. Run scripts/check_confirmations.py via stdin in inventory-worker. Latest paced repeat reached 2,486 confirmed/s during arrivals and 2,371/s including drain. Both paced tests missed 3,000/s. Investigate WAL write waits and commit count next.

Dec 27 IST. [WAL experiments](ARCHITECTURE.md#wal-writes-and-commit-frequency) retained the original Go queues and notifier. The 96k run accepted 3,473/s and confirmed 2,504/s during arrivals. Pass the expected confirmed count as the fourth settlement.sh argument. Use loadtest/wal.sh sample COUNT and let it exit normally. An external timeout inside the PostgreSQL container caused recovery. Check pg_is_in_recovery(), checkout workers, public regressions and extended reconciliation after disruptions. No changes to Redis persistence or database durability.
For OCI monitoring run checks pytest scripts/test_flow.py -k monitoring with TEST_MONITOR_GATEWAY=https://harshith-aiopen.duckdns.org and TEST_GATEWAY unset. The local HTTP gateway redirects on production.
