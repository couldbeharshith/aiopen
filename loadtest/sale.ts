import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

const base = __ENV.BASE || "http://gateway";
const checkout = __ENV.CHECKOUT || base;
const mode = __ENV.MODE || "smoke";
const n = Number(__ENV.N || (mode === "smoke" ? 5 : 500));
const vus = Math.min(n, Number(__ENV.VUS || 32));
const rate = Number(__ENV.RATE || 0);
const preconnect = __ENV.PRECONNECT === "1";
const festival = mode === "festival";
const strict = mode === "smoke" || (__ENV.STRICT === "1" && mode !== "hammer");
const stores = festival ? Number(__ENV.STORES || 500) : 1;
const products = festival ? Number(__ENV.PRODUCTS || 20) : 1;
const stock = festival ? 5 : mode === "hammer" ? Math.ceil(n / 10) : n;

if (!["smoke", "hammer", "checkout", "festival"].includes(mode) ||
    ![stores, products, n, vus].every(x => Number.isInteger(x) && x > 0) ||
    !Number.isInteger(rate) || rate < 0 || (rate && n % rate !== 0)) {
  throw Error("Choose a valid MODE and positive sizes. RATE must divide N.");
}

const runId = __ENV.RUN_ID || "";
if (runId && !/^bench-[0-9]{13}$/.test(runId)) throw Error("Invalid RUN_ID");
const saleStart = new Trend("sale_start_epoch_ms");
const connections = new Counter("preconnected");
const attempted = new Counter("attempted");
const accepted = new Counter("accepted");
const listingCalls = new Counter("listing_calls");
const reserveCalls = new Counter("reserve_calls");
const checkoutCalls = new Counter("checkout_calls");
const shed = new Counter("shed");
const sold = new Counter("sold_out");
const errors = new Rate("unexpected_errors");
const latency = new Trend("operation_ms", true);
const attemptLatency = new Trend("attempt_ms", true);
const elapsed = new Trend("sale_elapsed_ms", true);
const oversell = new Counter("oversell");
const mismatch = new Counter("mismatches");
const reserved = new Counter("held");
const confirmed = new Counter("confirmed");
const reads = new Trend("listing_ms", true);
const reserveLatency = new Trend("reserve_ms", true);
const checkoutLatency = new Trend("checkout_ms", true);

export const options = {
  scenarios: {
    ...(preconnect ? {
      connect: {
        executor: "per-vu-iterations", exec: "connect", vus, iterations: 1,
        maxDuration: "8s", gracefulStop: "0s",
      },
    } : {}),
    sale: {
      startTime: preconnect ? "9s" : "0s",
      ...(rate ? {
        executor: "constant-arrival-rate", rate, timeUnit: "1s", duration: n / rate + "s",
        preAllocatedVUs: vus, maxVUs: vus,
      } : {
        executor: "shared-iterations", vus, iterations: n, maxDuration: festival ? "12m" : "120s",
      }),
    },
  },
  thresholds: {
    ...(preconnect ? { preconnected: ["count==" + vus] } : {}),
    attempted: ["count==" + n],
    unexpected_errors: ["rate==0"], oversell: ["count==0"], mismatches: ["count==0"],
    accepted: [strict ? "count==" + n : "count>0"],
    ...(strict ? {
      "http_reqs{name:checkout}": ["count==" + n],
      confirmed: ["count==" + n], held: ["count==0"], shed: ["count==0"],
    } : {}),
    ...(mode === "hammer" ? { held: ["count==" + stock] } : {}),
    ...(rate ? { dropped_iterations: ["count==0"] } : {}),
  },
  batchPerHost: 32, setupTimeout: "10m", teardownTimeout: "10m",
  systemTags: ["status", "method", "name", "scenario", "expected_response"],
};

function params(name: string, token = "", key = "") {
  return {
    tags: { name },
    headers: {
      "Content-Type": "application/json",
      ...(token ? { Authorization: "Bearer " + token } : {}),
      ...(key ? { "Idempotency-Key": key } : {}),
    },
  };
}

function sku(run: string, index: number) {
  return {
    store_id: run + "-" + index % stores,
    product_id: run + "-p" + Math.floor(index / stores) % products,
  };
}

function batches(count: number, make, consume) {
  for (let i = 0; i < count; i += 32) {
    const batch = Array.from({ length: Math.min(32, count - i) }, (_, j) => make(i + j));
    http.batch(batch).forEach((response, j) => consume(response, i + j));
  }
}

export function setup() {
  const run = runId || "bench-" + Date.now();
  const tokens: string[] = [];
  const reservations: string[] = [];
  const seedRequest = i => [
    "POST", base + "/api/eval/setup",
    JSON.stringify({ ...sku(run, i), stock, users: i ? 0 : Math.min(n, 1000), flash: festival }),
    params("seed"),
  ];
  batches(stores * products, seedRequest, (response, i) => {
    if (response.status === 429) {
      // Retry only an explicit admission rejection; never retry an ambiguous seed write.
      console.warn("Setup seed 429 at SKU " + i + ", retrying once");
      sleep(Number(response.headers["Retry-After"] || 1));
      response = http.batch([seedRequest(i)])[0];
    }
    if (response.status !== 200) throw Error("seed " + response.status);
    if (!i) for (const user of response.json().users) tokens.push(user.token);
  });

  if (mode === "checkout") {
    const prepare = i => [
      "POST", base + "/api/cart/reserve", JSON.stringify({ ...sku(run, i), qty: 1 }),
      params("pre-reserve", tokens[i % tokens.length], run + "-" + i),
    ];
    let retryAt = 0;
    batches(n, prepare, (response, i) => {
      if (response.status === 429 || response.status === 503) {
        // Requests within a single HTTP batch were issued together.
        if (i >= retryAt) {
          console.warn("Setup HTTP " + response.status + " at reservation " + i + ", retrying once");
          sleep(Number(response.headers["Retry-After"] || 1));
          retryAt = (Math.floor(i / 32) + 1) * 32;
        }
        response = http.batch([prepare(i)])[0];
      }
      if (response.status !== 201) throw Error("pre-reserve " + response.status);
      const id = response.json().reservation_id;
      if (typeof id !== "string" || id.length !== 36) throw Error("Invalid reservation UUID");
      reservations.push(id);
    });
  }
  console.log(JSON.stringify({ run, stores, products, stock, mode, n, vus, rate }));
  // k6 copies setup data to each VU. Keep UUIDs contiguous to avoid allocating
  // tens of thousands of JS strings before each VU sends its first request.
  const chunks: string[] = [];
  for (let i = 0; i < reservations.length; i += 128) {
    chunks.push(reservations.slice(i, i + 128).join(""));
  }
  return { run, tokens, chunks };
}

// Optional warm connections. Make no reservations and leave every sale iteration in the test.
export function connect(data) {
  const item = sku(data.run, exec.vu.idInTest - 1);
  const url = base + "/api/stores/" + item.store_id + "/products";
  connections.add(Number(http.get(url, params("connect")).status === 200));
}

export default function(data) {
  const i = exec.scenario.iterationInTest;
  if (i >= n) return;
  saleStart.add(exec.scenario.startTime);
  attempted.add(1);
  const iterationStart = Date.now();
  const item = sku(data.run, i);
  const token = data.tokens[i % data.tokens.length];
  const offset = (i % 128) * 36;
  let reservation = data.chunks[Math.floor(i / 128)]?.slice(offset, offset + 36);
  let response;
  if (festival) {
    const listing = http.get(base + "/api/stores/" + item.store_id + "/products", params("catalog"));
    listingCalls.add(1);
    reads.add(listing.timings.duration);
    if (listing.status !== 200) errors.add(true);
  }
  if (!reservation) {
    response = http.post(base + "/api/cart/reserve", JSON.stringify({ ...item, qty: 1 }),
                         params("reserve", token));
    reserveCalls.add(1);
    reserveLatency.add(response.timings.duration);
    if (response.status === 201) reservation = response.json().reservation_id;
  }
  if (reservation && mode !== "hammer") {
    response = http.post(checkout + "/api/checkout", JSON.stringify({ reservation_id: reservation }),
                         params("checkout", token, reservation));
    checkoutCalls.add(1);
    checkoutLatency.add(response.timings.duration);
  }
  attemptLatency.add(Date.now() - iterationStart);
  elapsed.add(Date.now() - exec.scenario.startTime);
  latency.add(response.timings.duration);
  const ok = response.status === 201 && (mode === "hammer"
    ? Boolean(reservation)
    : Boolean(response.json().id && response.json().status));
  const overloaded = response.status === 429 && Boolean(response.headers["Retry-After"]);
  const exhausted = response.status === 409 && response.json().code === "SOLD_OUT";
  accepted.add(Number(ok));
  shed.add(Number(overloaded));
  sold.add(Number(exhausted));
  errors.add(!ok && !overloaded && !exhausted);
}

export function teardown(data) {
  let pending = Array.from({ length: stores * products }, (_, i) => i);
  const deadline = Date.now() + 60000;
  while (pending.length) {
    const retry: number[] = [];
    batches(pending.length, i => {
      const item = sku(data.run, pending[i]);
      const url = base + "/api/eval/stats?store_id=" + item.store_id + "&product_id=" + item.product_id;
      return ["GET", url, null, params("stats")];
    }, (response, i) => {
      if (response.status !== 200) throw Error("stats " + response.status);
      const s = response.json();
      if (mode !== "hammer" && s.held && Date.now() < deadline) {
        retry.push(pending[i]);
        return;
      }
      oversell.add(s.oversell_count);
      mismatch.add(Number(s.total !== stock || s.held + s.available + s.confirmed !== stock ||
          s.reservation_held !== s.held || s.reservation_confirmed !== s.confirmed));
      reserved.add(s.held);
      confirmed.add(s.confirmed);
    });
    pending = retry;
    if (pending.length) sleep(0.5);
  }
}

export function handleSummary(data) {
  const metric = name => data.metrics[name]?.values || {};
  const count = name => metric(name).count || 0;
  const seconds = metric("sale_elapsed_ms").max / 1000;
  const result = {
    run: runId || undefined,
    start_epoch_s: metric("sale_start_epoch_ms").min / 1000,
    end_epoch_s: metric("sale_start_epoch_ms").min / 1000 + seconds,
    active_seconds: seconds,
    mode, stores, products, stock, vus, rate, strict,
    ...(preconnect ? { preconnected: count("preconnected") } : {}),
    attempted: count("attempted"),
    dropped: count("dropped_iterations"), accepted: count("accepted"),
    attempted_rps: count("attempted") / seconds, accepted_rps: count("accepted") / seconds,
    listing_calls: count("listing_calls"), reserve_calls: count("reserve_calls"),
    checkout_calls: count("checkout_calls"),
    active_http_rps: (count("listing_calls") + count("reserve_calls") + count("checkout_calls")) / seconds,
    attempt_p95_ms: metric("attempt_ms")["p(95)"],
    reserve_p95_ms: metric("reserve_ms")["p(95)"], checkout_p95_ms: metric("checkout_ms")["p(95)"],
    operation_p95_ms: metric("operation_ms")["p(95)"], catalog_p95_ms: metric("listing_ms")["p(95)"],
    sold_out: count("sold_out"), shed: count("shed"), unexpected_error_rate: metric("unexpected_errors").rate,
    held: count("held"), confirmed: count("confirmed"),
    oversell: metric("oversell").count, mismatches: metric("mismatches").count,
  };
  return { stdout: JSON.stringify(result, null, 2) + "\n" };
}
