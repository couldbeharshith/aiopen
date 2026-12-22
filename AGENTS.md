# AGENTS.md: Blinkut Flash Sale

## Rule: keep ARCHITECTURE.md current (mandatory)

After every completed task, update `ARCHITECTURE.md` in the same commit as the task's changes. A task is not done until this is in place:

- **Implementation status:** move what the task built from planned to built.
- **Affected sections and diagrams:** update service sections, cross-cutting concerns, key decisions and Mermaid diagrams to match what now exists.
- **Change log:** add one short entry (task id, date, what changed architecturally).

`ARCHITECTURE.md` must stand on its own: never link into `.kiro/`, and never describe design-only behaviour as built.

## Project overview

Blinkut runs 500 dark stores and drops 50,000 units of 20 hot products at 20:00 on festival night. This repo rebuilds the flash-sale backend so it survives the spike with zero oversell, checkout that holds at 3,000+ requests per second, and app stock that lags the shelves by seconds.

- Python 3.13 monorepo of six services (FastAPI, Pydantic v2, Granian with uvloop, orjson, asyncpg, no ORM).
- Postgres 18 is the source of truth (one database and role per service). Redis 8 holds cache, rate limits and the waiting room. Redpanda (Kafka API) carries all events, written through a transactional outbox.
- Caddy is the TLS gateway. Everything runs with Docker Compose on one Azure VM (`Standard_D8as_v5`, Ubuntu 24.04) behind a DuckDNS hostname.
- The Next.js Web_UI (`web/`, TypeScript, Bun, Tailwind) is deployed on Vercel.
- Spec: `.kiro/specs/blinkut-flash-sale/` (`requirements.md`, `design.md`, `tasks.md`). The design is the reference for every detail summarized here.
- `.kiro/` (spec included) is local-only and gitignored. Never stage or commit it; if it lands in the index, remove it with `git rm -r --cached .kiro` and keep the files on disk.

The hackathon HTTP contract is fixed and must not change:

- `GET /api/stores/:storeId/products`
- `POST /api/cart/reserve`
- `POST /api/checkout` with an `Idempotency-Key` header
- `POST /api/payments/webhook` with `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
- `GET /api/orders/:id`
- `POST /api/eval/setup`
- Webhook secret on the deployment: `whsec_aiopen_r2_test` (the only secret allowed in the repo).

## Git and project workflow

- Always use Git for project work.
- Treat `./temp/` as the user's scratchpad. Add `/temp/` to the project's `.gitignore` and exclude it from all searches, reads, and edits.
- Keep the project's `AGENTS.md` current as the project changes.
- Update `ARCHITECTURE.md` after every completed task, in the same commit (see the rule at the top).
- Never run `git commit` or `git push` by default. The user reviews and commits by hand. `git pull` is allowed. If the task requires a commit or push, ask the user before starting code work.
- When the user explicitly asks you to make commits along the way or maintain Git history, make a series of meaningful commits. That request authorizes commits. Get separate permission to push.
- Keep commit messages under 15 words. Aim for 7 words or fewer.
- Add tests only if the user asks. You may ask about tests before starting a coding session.
- Keep comments minimal. Use descriptive names and clean, readable, well-formatted code in every language.
- Ask before writing change documentation. If approved, update an existing Markdown file or the project's `AGENTS.md` instead of creating a new Markdown file for each change. Maintain the project's `AGENTS.md` as instructed above.

## Technology and tooling

- Python: Use `uv` for dependency management. Keep `pyproject.toml` complete and current.
- Node versions: fnm is available. switch to any if needed but ask for permission before downloading new verions and state why needed.
- JS/TS: Use Bun for packages and scripts. Always prefer TypeScript unless the user says otherwise.
- New frontends: Use the latest Next.js unless the user says otherwise. New backend APIs: Use FastAPI.
- Prefer a monorepo unless the user says otherwise.
- When using CLI scaffolding such as `bunx` or `npx`, pass all options as flags and run noninteractively. Ask the user about choices first when needed.
- Docker: Use multi-stage builds and small base images. Minimize image sizes. For multiple containers, use Dockerfiles and a `docker-compose.yml`. Remove images created or pulled solely for one-off testing when they are no longer needed.
- Ask permission before downloading any large file, model, software, or library. Always ask before a download expected to exceed 200 MB. This limit can be ignored for libraries and frameworks. This rule is only for large downloads of models, assets etc. media.
- Keep `.gitignore` and `.env.example` in sync with changes.
- Use gitignored `./agent_temp/` for agent scratch files, temporary scripts, and data. Clean up your temporary files when finished to prevent clutter and unnecessary disk use.

## Service map

| Service (package) | Containers | Owns |
|---|---|---|
| Inventory (`services/inventory`) | `inventory-api` ×3, `inventory-worker` ×2 | Stock per store and product (source of truth), reservations, `POST /api/cart/reserve`, eval hooks, demo login, waiting room, internal attach. Worker: outbox relay, expiry sweeper, command consumer, admission ticker. |
| Checkout (`services/checkout`) | `checkout-api` ×2, `checkout-worker` ×2 | Orders, `POST /api/checkout`, `POST /api/payments/webhook`, `GET /api/orders/:id`, checkout saga. Worker: outbox relay, saga consumer, saga action runner. |
| Catalog (`services/catalog`) | `catalog-api` ×2, `catalog-projector` ×1 | CQRS read model, `GET /api/stores/:storeId/products` (L1 + Redis cache, ETag), SSE stock stream, replay command. |
| Payment_Mock (`services/payment_mock`) | `payment-mock` ×1 | Payment intents, cancel, refunds, delayed signed webhooks with fault injection. |
| Notifier (`services/notifier`) | `notifier` ×1 | Notifications from order and expiry events, `GET /api/notifications`, Restock_Advisor. |
| Ops_Copilot (`services/ops_copilot`) | `ops-copilot` ×1 | `POST /api/ops/ask`, DLQ admin API, MCP server at `/mcp`. |
| Shared (`libs/common`, package `common`) | none | Settings, logging, metrics, tracing, problem details, auth, Postgres pool, outbox and inbox, Kafka producer and consumer runner, rate limits, resilience, event models, webhooks, DLQ. |

Infrastructure containers: `gateway` (Caddy), `postgres` (databases `inventory`, `checkout`, `catalog`, `payments`, `notifier`), `redis`, `redpanda`, `redpanda-console` (operator profile), one-shot `migrate` (dbmate) and `topics-init` (rpk), observability (`prometheus`, `loki`, `tempo`, `alloy`, `grafana`, `postgres-exporter`, `redis-exporter`, `cadvisor`), `toxiproxy` (chaos profile).

Synchronous calls between services are limited to checkout → inventory attach and checkout → payment-mock. Everything else goes through Redpanda.

### Gateway routing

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

## Repo layout

Planned layout. Paths appear as their tasks land.

```text
.kiro/specs/blinkut-flash-sale/   spec: requirements, design, tasks (local-only, gitignored)
libs/common/                      shared library (src/common)
services/<name>/                  one uv workspace package per service (src/ layout, migrations/ for dbmate SQL)
docker/python.Dockerfile          shared multi-stage image, ARG SERVICE
docker-compose.yml                local stack; docker-compose.prod.yml and docker-compose.chaos.yml overrides
deploy/caddy/                     Caddyfile
deploy/postgres/                  postgresql.conf, init/ (roles and databases), migrate.sh (dbmate runner)
deploy/redpanda/topics-init.sh    topic creation (keep in sync with common.events.TOPICS)
deploy/grafana/                   provisioning and dashboards/flash-sale.json
deploy/host/setup.sh, deploy/deploy.sh   VM setup and rollout
deploy/helm/blinkut/              Helm chart
scripts/                          gen_keys.py, export_contracts.py, smoke.py
loadtest/                         k6 scripts (smoke.js, hammer.js, flash.js), runners, results/
chaos/                            chaos scripts and results/
docs/                             openapi/, events/*.schema.json, asyncapi.yaml
web/                              Next.js Web_UI
.github/workflows/ci.yml          CI: lint, pyright, pytest, image builds, gitleaks
.gitleaks.toml                    gitleaks defaults plus the webhook test secret allowlist
ARCHITECTURE.md                   living architecture record: diagrams, services, decisions, status, change log (updated every task)
README.md                         grader-facing guide
pyproject.toml, uv.lock           uv workspace root (members libs/*, services/*), ruff, pyright, pytest config
conftest.py                       Hypothesis profiles dev (100 examples, default) and ci (300 examples)
```

Python packages and console entrypoints (each service package has an `api` subpackage plus its worker module):

| Package (import name) | Entrypoints |
|---|---|
| `inventory` | `inventory-api` (`inventory.api.main:run`), `inventory-worker` (`inventory.worker.main:run`) |
| `checkout` | `checkout-api`, `checkout-worker` |
| `catalog` | `catalog-api`, `catalog-projector` (`catalog.projector.main:run`) |
| `payment-mock` (`payment_mock`) | `payment-mock` |
| `notifier` | `notifier` |
| `ops-copilot` (`ops_copilot`) | `ops-copilot` |

Runtime dependencies are pinned exactly in `libs/common/pyproject.toml`; services depend on `common`. `uvloop` carries the marker `sys_platform != 'win32'` so the workspace also syncs on Windows; Granian picks uvloop automatically on Linux.

## Commands

Planned commands. They become valid as the matching tasks land.

| Purpose | Command |
|---|---|
| Install Python deps | `uv sync` |
| Generate keys into `secrets/` | `uv run scripts/gen_keys.py` (keeps existing keys; `--rotate` replaces all, `--dir` sets the output) |
| Lint and format check | `uv run ruff check .` and `uv run ruff format --check .` |
| Type check | `uv run pyright` |
| All tests | `uv run pytest` |
| Test subsets | `uv run pytest -m unit`, `-m property`, `-m integration` (integration uses testcontainers and needs Docker) |
| Hypothesis CI profile | `uv run pytest --hypothesis-profile=ci` (or `HYPOTHESIS_PROFILE=ci`) |
| CI | `.github/workflows/ci.yml` on every push, PRs to `main` and manual dispatch: `uv sync --locked`, ruff, pyright, `pytest -m "not integration"` and `-m integration` with `--hypothesis-profile=ci`, image build per service, gitleaks. Actions are pinned to commit SHAs, uv to 0.8.4, gitleaks to 8.30.1 with its SHA-256; bump them deliberately |
| Secret scan | `gitleaks git . --config .gitleaks.toml --redact` (gitleaks 8.30+; only `whsec_aiopen_r2_test` is allowlisted) |
| Run a service locally | `uv run inventory-api` (any entrypoint above; APIs listen on port 8000) |
| Build one service image | `docker build -f docker/python.Dockerfile --build-arg SERVICE=inventory .` (run with `inventory-worker` as the command for the worker) |
| Local stack | `cp .env.example .env`, then `docker compose up -d --wait` (until task 4.9 wires services to the one-shots, `--wait` exits 1 after `migrate` and `topics-init` finish; use `up -d` and `docker compose ps -a`). Add `--profile operator` for redpanda-console. `docker compose down` keeps volumes; `-v` wipes them |
| Production stack | `docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build --wait` |
| Export contracts | `uv run scripts/export_contracts.py` |
| Catalog replay | `docker compose exec catalog-projector python -m catalog.replay` |
| DLQ tool | `python -m common.dlq list` and `python -m common.dlq replay` |
| Load test | k6 from the `grafana/k6` Docker image via the runner scripts in `loadtest/` (PowerShell and Bash) |
| Deployed smoke | `uv run scripts/smoke.py` |
| Web_UI | `bun install`, `bun run dev`, `bun run lint`, `bun run build` in `web/` |

## Conventions

- Error responses are RFC 9457 problem details: `{type, title, status, detail, code, correlation_id}`, `type` = `urn:blinkut:problem:<code-kebab>`. Raise `common.problems.ProblemError(status, code, detail)` from handlers; validation errors add an `errors` list.
- Auth: settings of services that handle tokens extend `common.auth.AuthSettings`; call `install_auth(app, ...)` at startup, then protect routes with `user: CurrentUser` or `Depends(require_service("checkout"))`. Outgoing internal calls send `ServiceTokenSigner.authorization_header(<target>)`.
- Service settings subclass `common.settings.ServiceSettings`. Log through `common.logging.get_logger()`; event names are dotted (`http.request`).
- Middleware is pure ASGI, never `BaseHTTPMiddleware`.
- APIs build their app with `common.app.create_app("<uv package name>", routers, lifespan, title=...)` and run it with `common.server.serve("<pkg>.api.main:app")`. Create routers with `common.app.create_router(...)` (orjson default for untyped routes; typed routes keep FastAPI's Pydantic serializer). Lifespans register readiness checks with `readiness(app).add(name, check)`. Never start the metrics server outside the lifespan in APIs; workers call `common.metrics.start_metrics_server(port)` themselves.
- Request handlers never publish to Kafka. Events go to the service's `outbox` table in the same transaction as the state change. A ruff banned-import rule (TID251 on `common.kafka.producer` and `confluent_kafka`, ignored outside `**/api/**`) enforces this in `api` packages.
- Consumers dedupe through the `inbox` table (or version guards in the catalog projector) inside the side-effect transaction, and store offsets only after commit.
- Money is integer paise. Timestamps are `timestamptz`. IDs are UUIDv7 unless noted. `order_id = uuid5(ORDER_NAMESPACE, reservation_id)`.
- Lock order is always reservation rows before SKU rows, SKU rows sorted by `(store_id, product_id)`.
- Database access goes through `common.db.Database` (`acquire()`, `transaction()`). Service migrations create `outbox` and `inbox` exactly as `common.outbox.OUTBOX_DDL` and `common.inbox.INBOX_DDL`.
- Logs are JSON lines via structlog with `timestamp`, `level`, `service`, `event`, `correlation_id`, `trace_id`, `span_id`. Metrics use route templates, never raw paths.
- Migrations are plain SQL run by dbmate, one folder per service database.
- In the inventory database, tables live in `public` and SQL functions in schema `inventory` (call them qualified, e.g. `inventory.reserve_batch`). The migration pins the database `search_path` to `public` because the role shares the schema's name; new functions set `search_path = public, pg_temp`.
- Tests: pytest, pytest-asyncio, Hypothesis, testcontainers. Property tests are named `test_property_<n>_<slug>` and map one-to-one to the design's Correctness Properties. Every test that needs Docker (testcontainers) also carries the `integration` marker, so `-m "not integration"` runs without Docker. Start one container per test module and reset tables per Hypothesis example.
- Secrets live in `.env` and `secrets/`, both gitignored. Every configuration key is listed in `.env.example`; add new keys there in the matching section.
- Service identities (JWT `iss`, JWKS `kid`, key file names) use the uv package names: `inventory`, `checkout`, `catalog`, `payment-mock`, `notifier`, `ops-copilot`. Access_Tokens use `iss` and `kid` `blinkut-identity` and `aud` `blinkut-api`.
- `scripts/gen_keys.py` writes to `secrets/`: `identity.pem` (Ed25519, inventory-api only), `service-<name>.pem` (one Ed25519 key per service), `admission-pass.key` (HMAC secret for Admission_Passes) and `jwks.json` (public OKP/Ed25519 keys with `kid`, `alg` `EdDSA`). Services read them from `SECRETS_DIR` (`/run/secrets` in containers); Compose mounts each container only the files it needs.
- `.gitattributes` forces LF for `*.sh`, `*.sql` and `*.lua` so they run inside Linux containers.
- Local k6 and chaos output goes to `loadtest/results/local/` and `chaos/results/local/` (gitignored). Deployment results in `loadtest/results/` and `chaos/results/` are committed.
- Commits: the user authorizes commits per task in this project. One small commit per finished subtask, staged by name, including its `ARCHITECTURE.md` update. Pushes to `origin` (`https://github.com/couldbeharshith/aiopen.git`, branch `main`) need explicit permission.

## Ports

| Component | Port |
|---|---|
| `gateway` (Caddy) | 80, 443 (only ports exposed publicly) |
| Every Python service HTTP | 8000 in the container |
| Every Python process `/metrics` | 9000 |
| Postgres | 5432 |
| Redis | 6379 |
| Redpanda Kafka API | 9092 (admin 9644) |
| redpanda-console | 8080 |
| Grafana | 3000 (public only via `/grafana/*`) |
| Prometheus | 9090 |
| Loki | 3100 |
| Tempo | 3200 |
| Alloy OTLP | 4317 gRPC, 4318 HTTP |
| Toxiproxy API | 8474 |

Host port mappings for local development are defined in `docker-compose.yml` and bind to `127.0.0.1` only: Postgres 5432, Redis 6379, Redpanda 9092 (the external listener, advertised as `127.0.0.1:9092`; containers use `redpanda:9092`) and admin 9644, redpanda-console 8080.

## Env flags

The authoritative list with defaults is `.env.example`, grouped by section (gateway, eval, auth, webhooks, Postgres, Redis and Redpanda, internal URLs, spike protection, inventory, checkout, Payment_Mock, catalog, notifier, Ops_Copilot, observability, Web_UI). Key flags:

| Key | Default | Effect |
|---|---|---|
| `EVAL_ENABLED` | `true` (grader deployment) | Mounts `/api/eval/*`; the gateway returns 404 when not `"true"` |
| `WEBHOOK_SECRET`, `WEBHOOK_TOLERANCE_S` | `whsec_aiopen_r2_test`, 300 | HMAC secret and timestamp window for `X-Signature` |
| `SECRETS_DIR` | `secrets` (`/run/secrets` in containers) | Location of keys from `gen_keys.py` |
| `ACCESS_TOKEN_TTL_S`, `JWT_LEEWAY_S` | 86400, 30 | Access_Token lifetime and verification leeway |
| `SERVICE_TOKEN_TTL_S`, `SERVICE_TOKEN_REUSE_S` | 300, 240 | Service_Token lifetime and cache reuse |
| `ADMISSION_PASS_TTL_S` | 120 | Admission_Pass validity |
| `RESERVATION_TTL_S` | 120 | Lifetime of a HELD reservation |
| `PAYMENT_WINDOW_S`, `RESERVATION_GRACE_S` | 600, 60 | Pending-payment lock and inventory safety margin |
| `RESERVE_MAX_QTY` | 10 | Max `qty` per reserve request (422 above) |
| `RESERVE_BATCH_MAX_SIZE`, `SOLD_OUT_FLAG_TTL_MS`, `RESERVE_CALL_TIMEOUT_MS` | 256, 250, 2000 | SKU batcher batch size, sold-out flag and unknown-SKU cache lifetime, bound on one `reserve_batch` call (503 after) |
| `QUEUE_BUDGET_MS` | 150 | Max wait for a DB connection or batch slot before 429 |
| `MAX_IN_FLIGHT` | 512 (Compose may override per service) | Concurrency limit for mutating routes |
| `RATE_LIMIT_USER_*`, `RATE_LIMIT_IP_*`, `RATE_LIMIT_LOGIN_IP_*` | 20/40, 5000/10000, 2/20 (rps/burst) | GCRA limits |
| `BREAKER_FAILURE_RATIO`, `BREAKER_MIN_CALLS`, `BREAKER_WINDOW_S`, `BREAKER_OPEN_S` | 0.5, 20, 10, 5 | Checkout → inventory circuit breaker |
| `INVENTORY_ATTACH_TIMEOUT_MS`, `PAYMENT_INTENT_TIMEOUT_MS` | 800, 300 | Synchronous call timeouts in checkout |
| `L1_TTL_MS` | 1000 | Catalog in-process cache freshness |
| `ADMISSION_RATE` | 50 | Waiting-room admissions per second per Flash_Product |
| `NEAREST_RADIUS_KM` | 10 | Fulfilment_Router radius |
| `MAX_SSE_CLIENTS` | 2000 | SSE client cap per replica |
| `ACCESS_LOG_SAMPLE` | 0.05 | Sampling of 2xx, 409 and 429 access logs |
| `DECLINE_RATE` | 0.0 (0.1 for our load and chaos runs) | Payment_Mock decline fraction |
| `WEBHOOK_MIN_DELAY_S`, `WEBHOOK_MAX_DELAY_S` | 0.5, 5 | Payment_Mock delivery delay |
| `DROP_RATE`, `DUPLICATE_RATE`, `ERROR_RATE` | 0 | Payment_Mock fault injection |
| `WEBHOOK_MAX_ATTEMPTS` | 8 | Webhook delivery retries |
| `VELOCITY_TAU_S`, `LEAD_TIME_S`, `COVER_S`, `SAFETY_STOCK` | 900, 1800, 7200, 10 | Restock_Advisor |
| `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL` | Gemini OpenAI-compatible endpoint, `gemini-flash-latest` | Ops_Copilot LLM |
| `COPILOT_TZ` | `Asia/Kolkata` | Clock-time interpretation |
| `OPS_API_KEY` | none | Operator bearer for `/api/ops/*`, `/mcp` and admin endpoints |
| `OPS_DASHBOARD_PASSWORD` | unset | Grafana basic auth at the gateway |
| `PUBLIC_HOSTNAME`, `ACME_EMAIL` | none | Caddy TLS site |
| `ALLOWED_ORIGINS` | Vercel URL | CORS at the gateway |
| `NEXT_PUBLIC_API_BASE_URL` | DuckDNS API host | Web_UI API base |

## Event catalog summary

Every event is wrapped in an envelope: `id` (UUIDv7), `type`, `source`, `time`, `correlation_id`, `causation_id`, `aggregate_id`, `aggregate_version`, `schema_version`, `data`. Kafka headers: `event_type`, `event_id`, `correlation_id`, `traceparent`, `schema_version`, `has_order` (inventory events only). Every inventory event carries a full stock snapshot `{total, available, held, confirmed, version, epoch}`.

| Topic | Partitions | Key | Retention | Producer | Events |
|---|---|---|---|---|---|
| `inventory.events.v1` | 24 | `store_id:product_id` | 30 days | inventory | `reservation.created`, `reservation.confirmed`, `reservation.released`, `reservation.expired`, `reservation.confirm_failed`, `stock.adjusted` |
| `inventory.catalog.v1` | 6 | `store:<id>` or `product:<id>` | compact + 30 days | inventory | `store.upserted`, `product.upserted` |
| `inventory.commands.v1` | 24 | `store_id:product_id` | 7 days | checkout | `inventory.confirm_reservation`, `inventory.release_reservation` |
| `checkout.orders.v1` | 12 | `order_id` | 30 days | checkout | `order.created`, `order.confirmed`, `order.failed`, `order.expired`, `order.refunded` |
| `<topic>.dlq` | 3 | original key | 30 days | consumers | original message plus `x-error`, `x-consumer`, `x-attempts`, `x-original-*` headers |

Consumer groups: `inventory-commands`, checkout saga consumer, `catalog-projector`, `notifier`, `restock`.

## Day-by-day plan

Full task list with requirement links: `.kiro/specs/blinkut-flash-sale/tasks.md`. Every task, on every day, ends with an `ARCHITECTURE.md` update in the same commit.

- **Day 1:** repo bootstrap (Git, uv workspace, `.env.example`, key generation); `common` foundations (settings, logging, problem details, metrics, health, app factory, tokens, event envelope and registry, Postgres helpers, outbox, inbox, relay, consumer runner); Compose infrastructure and shared Dockerfile; Inventory_Service (migrations, `reserve_batch`, transitions, SKU batcher, reserve, eval hooks, demo login, attach, command consumer, sweeper, Compose wiring, property and integration tests); CI pipeline. Checkpoint: tests pass, one SKU hammered locally with Oversell_Count 0.
- **Day 2:** Payment_Mock (webhook signing, intents, refunds, delivery worker with faults); Checkout_Service (migrations, idempotency store, saga `decide`, checkout, webhook, order query, worker, saga integration tests); Catalog_Service (projector, listing with caching and ETag, SSE, replay); Notification_Worker; local gateway routing. Checkpoint: full flow in Compose ends `CONFIRMED`.
- **Day 3:** spike protection (GCRA limiter, concurrency limiter, queue budget, waiting room); observability (tracing, business metrics, Prometheus, Loki, Tempo, Alloy, Grafana dashboard); contract documentation; k6 suite (smoke, hammer, festival); production Compose, TLS gateway and first VM deployment. Checkpoint: deployed stack passes smoke, k6 smoke passes with Oversell_Count 0.
- **Day 4:** Ops_Copilot (Prometheus and Loki tools, time resolution, deterministic analyzer, LLM layer, `/api/ops/ask`, MCP); DLQ tooling; festival seeding, Fulfilment_Router and Restock_Advisor; chaos suite; Helm chart and CI job; Web_UI; full deployment, load and chaos runs against it, README.md and a full ARCHITECTURE.md review. Checkpoint: everything deployed and documented.
- **Day 5:** grader dry run from a clean machine, small fixes only, final docs polish and AGENTS.md refresh. Final checkpoint: push and make the repository public.

## Status

- Day 1 in progress.
- Done: task 1 (repository bootstrap): 1.1 Git repository, `.gitignore`, `.gitattributes`, this file. 1.2 uv workspace, package skeletons and tool config. 1.3 `.env.example` and `scripts/gen_keys.py`. Follow-up to 1.1: `ARCHITECTURE.md` added; it now records status and a change log for every task.
- Done: 2.1 `common.settings`, `common.logging`, `common.context`, `common.problems`, `common.correlation` (wired into every API by the 2.2 app factory).
- Done: 2.2 `common.app` (`create_app`, `create_router`, `OrjsonResponse`), `common.metrics` (RED middleware, metrics server on `METRICS_PORT`), `common.health` (`/healthz`, `/readyz` with `Readiness` checks), `common.server` (Granian runner). All six APIs use `create_app`.
- Done: 3.2 `docker/python.Dockerfile` (`--build-arg SERVICE=<uv package>`, optional `APP=<console script>`; default `<SERVICE>-api`, else `<SERVICE>`; workers override the command) and `.dockerignore`.
- Done: 2.3 `common.auth` (Access_Token and Service_Token issue and verify, JWKS and key loaders, `require_user` / `require_service` dependencies; not yet used by any route).
- Done: 2.5 `common.events` (`Envelope[T]`, `EVENT_REGISTRY`, payload models for all 15 event types, `TOPICS`, `make_envelope`, `decode_envelope`, `ORDER_NAMESPACE` / `order_id_for`; no producers or consumers yet).
- Done: 2.7 `common.db` (`Database` pool: queue-budget acquire → 429 `OVERLOADED`, connection loss → 503 `DATABASE_UNAVAILABLE`, `transaction()`, `ping()`, orjson JSON codecs), `common.outbox` (`OutboxWriter`), `common.inbox` (`Inbox`); no service opens a database yet.
- Done: 2.8 `common.kafka.producer` (`AIOProducer`: own asyncio wrapper over `confluent_kafka.Producer`, because the library's `confluent_kafka.aio.AIOProducer` rejects headers), `common.kafka.settings` (`KafkaSettings`), `common.relay` (`OutboxRelay`); no worker runs the relay yet.
- Done: 2.9 `common.kafka.consumer` (`ConsumerRunner` with `Subscription` header pre-filters, per-partition ordered workers, transient retry with pause, 5 handler retries then `<topic>.dlq`, `create_consumer`; workers pass their `AIOProducer` as `dead_letters`; no worker runs a consumer yet).
- Done: 3.1 `docker-compose.yml` infrastructure (Postgres, Redis, Redpanda, redpanda-console, `topics-init`, `migrate`, top-level secrets), `deploy/postgres/`, `deploy/redpanda/topics-init.sh`, empty `services/<name>/migrations/`. New `.env` keys for memory sizing: `POSTGRES_SHARED_BUFFERS`, `POSTGRES_EFFECTIVE_CACHE_SIZE`, `REDIS_MAXMEMORY`, `REDPANDA_SMP`, `REDPANDA_MEMORY`.
- Done: 2.4 Property 11 test (`libs/common/tests/test_auth_properties.py`), 2.6 Property 15 test (`libs/common/tests/test_events_property.py`).
- Done: 2.11 Property 12 test (`libs/common/tests/test_inbox_property.py`, Inbox idempotency against Postgres 18.7 via testcontainers; dev dependency `testcontainers==4.15.0`). With 2.10 (Property 13), task 2 (`common` foundations) is complete.
- Done: 2.10 Property 13 test (`libs/common/tests/test_consumer_ordering_property.py`, per-partition ordering and offset storage in `ConsumerRunner` with brokerless fakes). Task 2 is complete.
- Done: 4.1 inventory migration (`services/inventory/migrations/20261223000000_create_inventory.sql`: tables, enum, checks, partial indexes, `outbox`, `inbox`) and the PL/pgSQL `inventory.reserve_batch` (outcomes `GRANTED`, `REPLAY`, `SOLD_OUT`, `LIMIT`; no rows for an unknown SKU); no Python code calls it yet.
- Done: 4.2 reservation transition migration (`services/inventory/migrations/20261223000100_reservation_transitions.sql`): `inventory.attach_reservation` (outcomes `ATTACHED`, `ALREADY_ATTACHED`, `NOT_FOUND`, `NOT_ACTIVE`; no stock change, no event), `inventory.confirm_reservation` (`CONFIRMED`, `RERESERVED`, `CONFIRM_FAILED` with a reason, `ALREADY_CONFIRMED`, `NOT_FOUND`), `inventory.release_reservation` (`RELEASED`, `IGNORED`, `NOT_FOUND`), `inventory.expire_due(limit)` and the outbox helper `inventory.write_event`. Callers (attach endpoint, command consumer with `Inbox.claim`, sweeper loop) run them inside their own transaction; no Python code calls them yet.
- Done: 4.3 `inventory.batcher.ReserveBatcher` (per-SKU lanes with one in-flight `inventory.reserve_batch` call, batches up to `RESERVE_BATCH_MAX_SIZE`, shared futures for duplicate idempotency keys, queue deadline → 429 `OVERLOADED`, call timeout `RESERVE_CALL_TIMEOUT_MS` → 503, sold-out flag refusing requests above the last seen `available`, short negative cache for unknown SKUs → `SkuNotFound` 404) and `inventory.settings.InventorySettings`. Not used by a route yet.
- Done: 5 CI pipeline (`.github/workflows/ci.yml`: jobs `lint`, `test` (unit and property, integration), `images` (six services, build and smoke check, no push), `gitleaks`; `.gitleaks.toml`). Validated locally with actionlint and the same commands; not yet run on GitHub.
- Done: 4.4 `POST /api/cart/reserve` (`services/inventory/src/inventory/api/reserve.py`): Access_Token auth, 422 validation (`qty` 1..`RESERVE_MAX_QTY`, ids 1–128 chars, numeric ids coerced to strings, `Idempotency-Key` 1–255 visible ASCII), 201 `{reservation_id, store_id, product_id, qty, expires_at}`, replays with `Idempotent-Replayed: true`, same key and SKU with another `qty` → 422 `IDEMPOTENCY_KEY_REUSED`, 404 `NOT_FOUND`, 409 `SOLD_OUT` / `PURCHASE_LIMIT`, 429 / 503 with `Retry-After`. `inventory/api/runtime.py`: lifespan builds an `InventoryRuntime` (settings, `Database`, one `ReserveBatcher`) on `app.state.inventory`, reached through the `Runtime` dependency; installs the Access_Token verifier and the `postgres` readiness check. `InventoryApiSettings` (in `inventory.settings`) adds `AuthSettings` and `RESERVE_MAX_QTY`. Admission_Pass, rate limits and `allow_nearest` are not wired yet.
- Done: 4.5 eval hooks and demo login. `inventory/api/eval_hooks.py` (`POST /api/eval/setup`, `GET /api/eval/stats`; mounted only when `EVAL_ENABLED` is exactly `true`, read at import by `InventoryRouteSettings`, default off), `inventory/api/demo_login.py` (`POST /api/auth/demo-login`, not rate-limited until 13.1), `inventory/seed.py` (`seed_sku` retries 55P03/40P01 up to 5 times then 503 `SEED_BUSY`; `sku_stats` with Oversell_Count from current-epoch reservation rows), `inventory/identity.py` (UUIDv7 users, tokens issued in a thread), `inventory/api/fields.py` (shared `SkuPart`, `problem`). Migration `20261223000200_eval_seed.sql`: `inventory.seed_sku` (releases active reservations with `reservation.released` reason `reseed`, resets counters, bumps epoch and version, writes `store.upserted`, `product.upserted`, `stock.adjusted`), `inventory.write_catalog_event` (topic `inventory.catalog.v1`), `version` on `stores` and `products`. The lifespan loads `identity.pem` into `InventoryRuntime.identity_key`.
- Done: 4.6 internal attach. `inventory/api/attach.py` (`POST /internal/reservations/{reservation_id}/attach`, `require_service("checkout")`, body `{order_id, user_id}`; 200 `{reservation_id, order_id, user_id, store_id, product_id, qty, unit_price_paise, amount_paise, status, expires_at}`, a repeat for the same order adds `Idempotent-Replayed: true`; 404 `NOT_FOUND` for unknown or another user's; 409 `RESERVATION_NOT_ACTIVE`; 401, 422, 429, 503), `inventory/attach.py` (calls `inventory.attach_reservation`, bounded at 2 s → 503). `InventoryApiSettings` adds `PAYMENT_WINDOW_S`, `RESERVATION_GRACE_S` and `attach_hold`; the lifespan installs the Service_Token verifier (audience `inventory`).
- Done: 4.7 inventory command consumer handler (`inventory/worker/commands.py`, `InventoryCommandHandler`: group `inventory-commands`, `Inbox.claim` plus `inventory.confirm_reservation` / `inventory.release_reservation` in one transaction; not run by a process until 4.9).
- ARCHITECTURE.md was condensed to about 290 lines; keep it short (one change-log line per task, no per-task deep dives).
- Done: 4.8 expiry sweeper (`inventory/worker/sweeper.py`, `ExpirySweeper`: `inventory.expire_due(500)` every 500 ms, immediate re-run on a full batch, logs counts, survives DB errors; not run by a process until 4.9).
- Done: 4.9 `inventory.worker.main:run` (`InventoryWorkerSettings`; relay, sweeper and command consumer as supervised asyncio tasks, SIGTERM graceful stop, any task ending exits 1) and Compose `inventory-api` x3 / `inventory-worker` x2 (`deploy.replicas`, healthchecks, depend on `migrate`, `topics-init`, Postgres, Redpanda; API mounts `jwks.json` and `identity.pem`). Validate Compose with `docker compose --env-file .env.example config -q` when `.env` is missing.`n- Next: 4.10–4.13.
