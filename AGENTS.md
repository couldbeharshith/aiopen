# Blinkut Flash Sale

The hiring challenge rewards zero oversell, sustained checkout throughput and a catalog that tracks stock within seconds. Keep the review path short. Prefer direct SQL, small typed modules and comments explaining races. ARCHITECTURE.md describes the system and records each completed task in the same commit.

## Scope and acceptance

- Phase 1 (Dec 23, active). Real PostgreSQL contention must never grant more than seeded stock. Retries must replay successful reservations even after sellout. Complete the authenticated checkout, durable mock payment and signed webhook flow. Prove success, decline, timeout, duplicate delivery and compensation in Docker. Stop for review.
- Phase 2 (Dec 24, pending approval). Catalog projection, caching, replay, notifications, limits, waiting room, backpressure, gateway, contracts, RED dashboard and a first deployment benchmark. Ask before provisioning Azure. Budget is USD 100 through January 31. Host is harshith-aiopen.duckdns.org.
- Phase 3 (Dec 25, pending approval). Gemini Flash through the OpenAI SDK, DLQ replay, consumer recovery, nearest store, velocity suggestions, Helm and Next.js demo on Vercel. Demonstrate 500 stores, 20 products and 50,000 units.
- Dec 26–27. Reconcile real k6 results, fix defects, review secrets and public links, finish README (setup, env, demo login, feature status, AI usage), verify incognito access. Deadline Dec 27 at 23:59 IST. Keep the deployment live through Jan 31.

## Working agreement

- Use Docker for execution, including tests and checks. Use uv for Python 3.13, Bun and TypeScript for web. No unrequested large assets or model downloads.
- Tests and meaningful commits and pushes to origin/main are authorized for this work. Stage by name. Keep messages under 15 words. Update this file and ARCHITECTURE.md with each milestone. Never publish the repo or submit on the user's behalf without approval.
- Never access temp/. Use gitignored agent_temp/ for scratch, then clean up. Keep .kiro/ local. The old plan there is superseded. Preserve unrelated user edits.
- Secrets stay in ignored .env and secrets/. Keep .env.example synchronized. Only the mandated public webhook test secret whsec_aiopen_r2_test belongs in Git. Never print expanded Compose configuration or credentials.
- Start with docker compose up -d --build --wait after configuring .env and generating keys. Build tooling with docker compose build checks. Run docker compose run --rm --no-deps checks pytest scripts/test_flow.py against the local stack with EVAL_ENABLED=true. It creates isolated test SKUs.
- Inventory API and worker are built. The worker and API share a Docker build. The sold-out shortcut only handles unkeyed requests. Payment Mock persists each intent and callback deadline. Cancellation refunds a capture or leaves a tombstone. Checkout is next.

## Contracts and invariants

- Preserve GET /api/stores/:storeId/products, POST /api/cart/reserve, POST /api/checkout (Idempotency-Key), POST /api/payments/webhook, GET /api/orders/:id and flag-gated POST /api/eval/setup. Keep grader payloads and 409 sold-out / 429 Retry-After behavior. Document every event.
- FastAPI via common.app, pure ASGI, common.auth, RFC 9457 ProblemError, asyncpg via common.db. Use integer paise, timestamptz, UUIDv7 and deterministic order_id_for(reservation_id). Lock reservations before sorted SKU rows.
- PostgreSQL per-service databases. Store mutations and outbox records together. No direct broker writes in handlers. Consumers claim inbox entries inside their transaction and store offsets after commit. Keep common.events and deploy/redpanda/topics-init.sh aligned.
- The six packages live in services/. Shared helpers live in libs/common. Migrations use dbmate. Only checkout calls inventory attach and payment synchronously. The provider sends delayed signed callbacks. All other cross-service updates use Redpanda.
