import http from "k6/http";
import exec from "k6/execution";
import { sleep } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

const base = __ENV.BASE || "http://gateway";
const checkout = __ENV.CHECKOUT || base;
const mode = __ENV.MODE || "smoke";
const n = Number(__ENV.N || (mode === "smoke" ? 5 : 500));
const vus = Math.min(n, Number(__ENV.VUS || 32));
const elapsed = new Trend("sale_elapsed_ms", true);
const accepted = new Counter("accepted");
const shed = new Counter("shed");
const sold = new Counter("sold_out");
const errors = new Rate("unexpected_errors");
const latency = new Trend("operation_ms", true);
const oversell = new Counter("oversell");
const rate = Number(__ENV.RATE || 0);
export const options = {
  scenarios: { sale: rate ? {
    executor:"constant-arrival-rate", rate, timeUnit:"1s", duration: Math.floor(n/rate)+"s",
    preAllocatedVUs:vus, maxVUs:vus,
  } : {executor:"shared-iterations", vus, iterations:n, maxDuration:"120s"} },
  thresholds: {unexpected_errors:["rate==0"], oversell:["count==0"], accepted:["count>0"]},
  batchPerHost:32, setupTimeout:"120s", teardownTimeout:"120s"
};

function params(token="", key="") {
  return {headers:{"Content-Type":"application/json",
    ...(token ? {Authorization:"Bearer "+token} : {}),
    ...(key ? {"Idempotency-Key":key} : {})}};
}

export function setup() {
  const sku = {store_id:"bench-"+Date.now(), product_id:"sale"};
  const stock = mode === "hammer" ? Math.ceil(n/10) : n;
  const seed = http.post(base+"/api/eval/setup", JSON.stringify({...sku,stock,users:Math.min(n,1000)}), params());
  if(seed.status !== 200) throw Error("seed "+seed.status);
  const tokens = seed.json().users.map(u=>u.token);
  const reservations:string[] = [];
  if(mode === "checkout") {
    for(let i=0;i<n;i+=32) {
      const batch = Array.from({length:Math.min(32,n-i)}, (_,j)=>[
        "POST",base+"/api/cart/reserve", JSON.stringify({...sku,qty:1}), params(tokens[(i+j)%tokens.length])
      ]);
      for(const r of http.batch(batch)) {
        if(r.status!==201) throw Error("pre-reserve "+r.status);
        reservations.push(r.json().reservation_id);
      }
    }
  }
  return {sku,stock,tokens,reservations};
}

export default function(data) {
  const i = exec.scenario.iterationInTest;
  const token = data.tokens[i%data.tokens.length];
  let reservation = data.reservations[i];
  let response;
  if(!reservation) {
    response = http.post(base+"/api/cart/reserve",JSON.stringify({...data.sku,qty:1}),params(token));
    if(response.status===201) reservation=response.json().reservation_id;
  }
  if(reservation && mode!=="hammer") {
    response=http.post(checkout+"/api/checkout",JSON.stringify({reservation_id:reservation}),params(token,reservation));
  }
  elapsed.add(Date.now()-exec.scenario.startTime);
  latency.add(response.timings.duration);
  const ok = response.status===201;
  const overloaded = response.status===429 && Boolean(response.headers["Retry-After"]);
  const exhausted = response.status===409 && response.json().code==="SOLD_OUT";
  accepted.add(Number(ok));
  shed.add(Number(overloaded));
  sold.add(Number(exhausted));
  errors.add(!ok && !overloaded && !exhausted);
}

export function teardown(data) {
  const url=base+"/api/eval/stats?store_id="+data.sku.store_id+"&product_id=sale";
  let counts;
  for(let i=0;i<60;i++){
    const r=http.get(url);
    if(r.status!==200) throw Error("stats "+r.status);
    counts=r.json();
    if(mode==="hammer" || !counts.held) break;
    sleep(0.5);
  }
  console.log(JSON.stringify(counts));
  oversell.add(counts.oversell_count);
  if(counts.held+counts.available+counts.confirmed!==data.stock) throw Error("stock mismatch");
}
