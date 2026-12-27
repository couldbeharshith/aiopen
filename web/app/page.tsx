"use client";
import { useState, useEffect, useRef } from "react";
import {
  Zap,
  MapPin,
  ChevronDown,
  Copy,
  Server,
  ExternalLink,
  Activity,
  ShoppingBag,
  ArrowRight,
  Check,
  X,
  Search,
  Radio,
} from "lucide-react";
import { Box, Rangoli } from "./Art";

const base = process.env.NEXT_PUBLIC_API_BASE_URL || "http://localhost:8088";
function BackendInfo() {
  const [copied, setCopied] = useState(false);
  const origin = base.replace(/\/$/, "");
  const url = useRef<HTMLAnchorElement>(null);

  async function copyUrl() {
    try {
      await navigator.clipboard.writeText(origin);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1800);
    } catch {
      if (url.current) window.getSelection()?.selectAllChildren(url.current);
    }
  }

  return (
    <aside className="backend" aria-label="Backend API">
      <div className="backend-inner">
        <div className="endpoint">
          <Server size={16} aria-hidden="true" />
          <strong>API</strong>
          <a ref={url} href={origin + "/docs/inventory.json"} target="_blank"
            rel="noopener noreferrer" title="Open inventory OpenAPI specification">
            {origin}
          </a>
          <button onClick={copyUrl} aria-label={copied ? "Copied" : "Copy API URL"}
            title={copied ? "Copied" : "Copy API URL"}>
            {copied ? <Check size={16} /> : <Copy size={16} />}
          </button>
        </div>
        <details>
          <summary>Backend info <ChevronDown size={15} /></summary>
          <div className="backend-panel">
            <ol>
              <li><b>Go</b> batches reservations by store and SKU.</li>
              <li><b>Redis</b> admits flash buyers in FIFO order.</li>
              <li><b>PostgreSQL</b> confirms stock and orders atomically after signed payments.</li>
              <li><b>Redpanda</b> carries versioned outbox events to refresh cached listings.</li>
              <li><b>3,070 paid orders/s</b> over a two-minute single-SKU test, including drain, with zero oversell.</li>
            </ol>
            <a href="https://github.com/couldbeharshith/aiopen/blob/main/ARCHITECTURE.md#production-purchase-results"
              target="_blank" rel="noopener noreferrer">
              Benchmark results <ExternalLink size={14} />
            </a>
          </div>
        </details>
      </div>
    </aside>
  );
}

type Item = {
  product_id: string;
  name: string;
  price_paise: number;
  available: number;
};
type Order = { id: string; status: string };
type Purchase = {
  item: Item;
  store: string;
  key: string;
  reservation?: string;
  order?: Order;
};
type Suggestion = {
  product_id: string;
  name: string;
  sold_15m: number;
  replenish: number;
};
const categories = ["All treats", "Mithai", "Dry fruits", "Snacks"];
const branch = (n: number) => "BLR-" + String(n).padStart(3, "0");
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));
const terminal = (status?: string) =>
  ["CONFIRMED", "FAILED", "EXPIRED", "REFUNDED", "CANCELLED"].includes(
    status || "",
  );
const message = (err: unknown) =>
  err instanceof Error ? err.message : "Please try again.";

class SoldOut extends Error {}

async function api(path: string, body?: object, token?: string, key?: string) {
  const response = await fetch(base + "/api/" + path, {
    method: body ? "POST" : "GET",
    headers: {
      ...(body && { "Content-Type": "application/json" }),
      ...(token && { Authorization: "Bearer " + token }),
      ...(key && { "Idempotency-Key": key }),
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(path === "ops/ask" ? 95000 : 9000),
  });
  const data = await response.json().catch(() => null);
  if (!response.ok) {
    if (data?.type === "urn:blinkut:problem:sold-out")
      throw new SoldOut("That pack just sold out. Try another store.");
    if (response.status === 429 && path === "ops/ask")
      throw new Error("Another analysis is running. Try again in a few seconds.");
    if (response.status === 429)
      throw new Error(
        "Waiting room · retry in " +
          (response.headers.get("Retry-After") || 1) +
          "s",
      );
    if (response.status === 401) throw new Error("Check your access token.");
    throw new Error(data?.detail || "Request failed (" + response.status + ")");
  }
  return data;
}

function Operations({ store, guest }: { store: string; guest: () => Promise<string> }) {
  const [rows, setRows] = useState<Suggestion[]>();
  const [answer, setAnswer] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState(false);
  useEffect(() => {
    let current = true;
    const refresh = () =>
      api("stores/" + store + "/restock-suggestions")
        .then((data) => {
          if (current) {
            setRows(data);
            setError(false);
          }
        })
        .catch(() => {
          if (current) setError(true);
        });
    refresh();
    const timer = setInterval(refresh, 10000);
    return () => {
      current = false;
      clearInterval(timer);
    };
  }, [store]);
  return (
    <section className="ops">
      <article>
        <h2>Restock · {store}</h2>
        <p>
          Next hour’s demand based on the last 15 minutes of confirmed sales.
        </p>
        {error
          ? "Unable to load suggestions."
          : !rows
            ? "Loading…"
            : !rows.length
              ? "No shortages projected."
              : rows.map((row) => (
                  <p key={row.product_id}>
                    <b>{row.name}</b> · {row.sold_15m} sold · Add{" "}
                    {row.replenish}
                  </p>
                ))}
        <hr />
        <h3>Developer tools</h3>
        {["catalog", "inventory", "checkout", "events", "ops-copilot"].map(
          (doc) => (
            <a key={doc} href={base + "/docs/" + doc + ".json"}>
              {doc} ↗{" "}
            </a>
          ),
        )}
        <a href={base + "/grafana/"}>Grafana ↗</a>
      </article>
      <article>
        <h2>Incident copilot</h2>
        <p>Compare checkout errors in Prometheus and Loki. Times are in IST.</p>
        <form
          onSubmit={async (e) => {
            e.preventDefault();
            const fields = new FormData(e.currentTarget);
            setBusy(true);
            setAnswer("");
            try {
              const report = await api(
                "ops/ask",
                { question: fields.get("question") },
                await guest(),
              );
              setAnswer(
                report.source +
                  " · " +
                  report.end_ist +
                  "\n" +
                  report.answer +
                  "\n\n" +
                  JSON.stringify(report.evidence, null, 2),
              );
            } catch (err) {
              setAnswer(message(err));
            } finally {
              setBusy(false);
            }
          }}
        >
          <input
            name="question"
            aria-label="Question"
            defaultValue="Why did checkout errors spike just now?"
            required
            maxLength={240}
          />
          <button disabled={busy}>
            {busy ? "Checking telemetry…" : "Investigate"}
          </button>
        </form>
        <pre>{answer}</pre>
      </article>
    </section>
  );
}

export default function Home() {
  const [store, setStore] = useState(branch(1));
  const [items, setItems] = useState<Item[]>([]);
  const [offline, setOffline] = useState(false);
  const [category, setCategory] = useState(0);
  const [query, setQuery] = useState("");
  const [ops, setOps] = useState(false);
  const [purchase, setPurchase] = useState<Purchase>();
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [target, setTarget] = useState("");
  const token = useRef("");
  async function guest() {
    if (!token.current) {
      const session = await api("auth/demo-login", { name: "Guest " + crypto.randomUUID() });
      token.current = session.token;
    }
    return token.current;
  }
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    let active = true,
      timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const result = await api("stores/" + store + "/products");
        if (active) {
          setItems(result.products);
          setOffline(false);
        }
      } catch {
        if (active) setOffline(true);
      }
      if (active) timer = setTimeout(refresh, document.hidden ? 15000 : 3000);
    }
    refresh();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [store]);
  function select(item: Item) {
    setNotice("");
    setTarget("");
    setPurchase({ item, store, key: crypto.randomUUID() });
    dialog.current?.showModal();
  }
  async function buy(p: Purchase) {
    setBusy(true);
    setNotice("");
    try {
      await guest();
      if (!p.reservation) {
        const result = await api(
          "cart/reserve",
          { store_id: p.store, product_id: p.item.product_id, qty: 1 },
          token.current,
          p.key,
        );
        p = { ...p, reservation: result.reservation_id };
        setPurchase(p);
      }
      let order: Order =
        p.order ||
        (await api(
          "checkout",
          { reservation_id: p.reservation },
          token.current,
          p.key,
        ));
      setPurchase({ ...p, order });
      for (let n = 0; n < 30 && !terminal(order.status); n++) {
        await pause(1000);
        order = await api("orders/" + order.id, undefined, token.current);
        setPurchase({ ...p, order });
      }
      if (!terminal(order.status))
        setNotice("Payment is still processing. Check this order again.");
    } catch (err) {
      if (err instanceof SoldOut && !p.reservation) {
        setTarget("");
        setPurchase({ ...p, store, item: { ...p.item, available: 0 } });
      }
      setNotice(message(err));
    } finally {
      setBusy(false);
    }
  }
  async function nearest(p: Purchase) {
    setBusy(true);
    setNotice("");
    try {
      const found = await api(
        "stores/" +
          store +
          "/nearest?product_id=" +
          encodeURIComponent(p.item.product_id),
      );
      if (!found) {
        setNotice("Sold out across nearby stores.");
        return;
      }
      setTarget(found.distance_km.toFixed(2) + " km away");
      setPurchase({ ...p, store: found.store_id });
    } catch (err) {
      setNotice(message(err));
    } finally {
      setBusy(false);
    }
  }
  const filtered = items.filter(
    (item, i) =>
      (!category || category === (i < 10 ? 1 : i < 15 ? 2 : 3)) &&
      item.name.toLowerCase().includes(query.toLowerCase()),
  );
  const order = purchase?.order;
  return (
    <>
      <header>
        <nav>
          <strong>
            <Zap fill="#ff6b29" strokeWidth={0} size={32} />
            blinkut
          </strong>
          <label className="location">
            <MapPin size={18} />
            Bengaluru · {store}
            <ChevronDown size={16} />
            <select
              aria-label="Store"
              value={store}
              onChange={(e) => {
                setItems([]);
                setStore(e.target.value);
              }}
            >
              {Array.from({ length: 500 }, (_, i) => (
                <option key={i}>{branch(i + 1)}</option>
              ))}
            </select>
          </label>
          <button className="tool" onClick={() => setOps(!ops)}>
            {ops ? <ShoppingBag /> : <Activity />}
            {ops ? "Shop" : "Operations"}
          </button>
        </nav>
      </header>
      <BackendInfo />
      <main>
        {ops ? (
          <Operations key={store} store={store} guest={guest} />
        ) : (
          <>
            <section className="banner">
              <Rangoli />
              <div>
                <b>
                  <Radio size={16} /> BENGALURU FESTIVAL DROP
                </b>
                <h1>
                  Sweet rush<span>.</span>
                </h1>
                <p>20 festive favourites across 500 stores</p>
              </div>
            </section>
            <div className="row">
              <h2>Shop the drop</h2>
              <small className={offline ? "down" : ""}>
                {offline
                  ? "Reconnecting"
                  : items.length
                    ? "Live stock"
                    : "Syncing"}
              </small>
              <label className="search">
                <Search size={18} />
                <input
                  type="search"
                  placeholder="Search treats"
                  aria-label="Search treats"
                  value={query}
                  onChange={(e) => setQuery(e.target.value)}
                />
              </label>
            </div>
            <div className="filters">
              {categories.map((name, i) => (
                <button
                  key={name}
                  aria-pressed={category === i}
                  onClick={() => setCategory(i)}
                >
                  {name}
                </button>
              ))}
            </div>
            <section className="grid">
              {filtered.map((item) => (
                <article key={item.product_id}>
                  <Box
                    name={item.name}
                    index={Number(item.product_id.slice(1)) - 1}
                  />
                  <div className="info">
                    <h3>{item.name}</h3>
                    <p>
                      {item.available
                        ? item.available + " left"
                        : "Sold out here"}
                    </p>
                    <div className="row">
                      <strong>₹{item.price_paise / 100}</strong>
                      <button onClick={() => select(item)}>
                        {item.available ? "Buy" : "Nearby"}{" "}
                        <ArrowRight size={16} />
                      </button>
                    </div>
                  </div>
                </article>
              ))}
            </section>
            {!filtered.length && (
              <p>
                {items.length
                  ? "No matching treats."
                  : offline
                    ? "Catalog unavailable. Retrying…"
                    : "Waiting for store inventory…"}
              </p>
            )}
          </>
        )}
      </main>
      <dialog
        ref={dialog}
        onCancel={(e) => {
          if (busy) e.preventDefault();
        }}
        aria-label="Checkout"
      >
        {purchase && (
          <>
            <button
              className="close"
              aria-label="Close"
              disabled={busy}
              onClick={() => dialog.current?.close()}
            >
              <X />
            </button>
            <Box
              name={purchase.item.name}
              index={Number(purchase.item.product_id.slice(1)) - 1}
            />
            <h2>{purchase.item.name}</h2>
            <p>
              {purchase.store} {target} · 1 pack · ₹
              {purchase.item.price_paise / 100}
            </p>
            <p aria-live="polite">
              {order
                ? order.status.replaceAll("_", " ")
                : busy
                  ? "Checking availability…"
                  : "Demo checkout · no real charge"}
            </p>
            {order && <code>{order.id}</code>}
            <p role="status">{notice}</p>
            {terminal(order?.status) ? (
              <button onClick={() => dialog.current?.close()}>
                <Check />
                Done
              </button>
            ) : !purchase.item.available && !target ? (
              <button disabled={busy} onClick={() => nearest(purchase)}>
                Find closest store
              </button>
            ) : (
              <button disabled={busy} onClick={() => buy(purchase)}>
                {order
                  ? "Check order"
                  : purchase.reservation
                    ? "Retry checkout"
                    : "Reserve & pay"}
              </button>
            )}
          </>
        )}
      </dialog>
    </>
  );
}
