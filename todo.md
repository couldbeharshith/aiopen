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
- [ ] Gateway routing, CORS, TLS and deployment configuration.
- [ ] OpenAPI and all event schemas.
- [ ] Correlated logs, business metrics, RED dashboard and log search.
- [ ] Docker k6 smoke, single SKU, checkout and festival runs with independent reconciliation.
- [ ] Ask for Azure VM, check budget, deploy and run baseline from separate host.

## Dec 24 · Phase 3 · Complete features after approval
- [ ] Gemini via OpenAI SDK with read-only metric and log tools. Demonstrate an incident.
- [ ] DLQ inspection and replay, kill a consumer and verify recovery.
- [ ] Seed 500 stores, 20 products, 50,000 units. Nearest store, velocity suggestions, Helm.
- [ ] Next.js demo on Vercel, public API integration and incognito walkthrough.

## Dec 25 · Integration and feature freeze
- [ ] Rehearse automated grader and interview. Profile CPU, database waits, broker lag and cache.
- [ ] README setup, env, test logins, feature status, AI log, results and architecture review.

## Dec 26 · Test buffer
- [ ] Repeat burst, saturation, failure, soak, replay and reconciliation tests on deployment.
- [ ] Compare successful throughput, p95, errors, stock lag and cost. Fix measured bottlenecks.

## Dec 27 · Final buffer · submit before 23:59 IST
- [ ] Only consider partial or full Go migration with profiling evidence and time for parity tests.
- [ ] Clean setup, history and secrets scan, five days of real commits, public repo and live link.
- [ ] Confirm January 31 uptime plan. Prepare three-line summary and verify links before user submits.
