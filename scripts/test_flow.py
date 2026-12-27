"""Run inside the Compose network with EVAL_ENABLED=true."""

import asyncio
import json
import os
import time
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr

from common.webhooks import sign

PUBLIC = os.getenv("TEST_GATEWAY", "").rstrip("/")
INVENTORY = (PUBLIC or "http://inventory-api:8000") + "/api"
CHECKOUT = (PUBLIC or "http://checkout-api:8000") + "/api"
local_only = pytest.mark.skipif(bool(PUBLIC), reason="Requires the private Compose network")


@pytest.fixture
async def client():
    async with httpx.AsyncClient(timeout=10) as http:
        yield http


async def seed(client, stock=1, users=1, store="flow"):
    sku = {"store_id": store, "product_id": uuid4().hex}
    response = await client.post(
        f"{INVENTORY}/eval/setup", json={**sku, "stock": stock, "users": users}
    )
    return sku, [
        {"Authorization": "Bearer " + u["token"]}
        for u in response.raise_for_status().json()["users"]
    ]


async def stats(client, sku):
    response = await client.get(f"{INVENTORY}/eval/stats", params=sku)
    return response.raise_for_status().json()


async def reserve(client, sku, headers, qty=1):
    return await client.post(f"{INVENTORY}/cart/reserve", headers=headers, json={**sku, "qty": qty})


async def test_last_unit_retry(client):
    sku, (user,) = await seed(client)
    headers = {**user, "Idempotency-Key": "last"}
    first = await reserve(client, sku, headers)
    assert first.status_code == 201
    retry = await reserve(client, sku, headers)
    assert retry.status_code == 201
    assert retry.json() == first.json()
    assert retry.headers["Idempotent-Replayed"] == "true"
    assert (await reserve(client, sku, headers, 2)).status_code == 422


async def test_reservation_batch_replays_and_limits(client):
    sku, (buyer, other) = await seed(client, stock=7, users=2)
    keyed = {**buyer, "Idempotency-Key": "same-hold"}
    replies = await asyncio.gather(
        *(reserve(client, sku, keyed, 2) for _ in range(12)),
        reserve(client, sku, other, 3),
    )
    assert all(r.status_code == 201 for r in replies)
    assert len({r.json()["reservation_id"] for r in replies[:-1]}) == 1
    assert all(r.json()["qty"] == 2 for r in replies[:-1])
    assert replies[-1].json()["qty"] == 3
    assert (await reserve(client, sku, keyed, 1)).status_code == 422
    assert (await reserve(client, sku, other, 3)).status_code == 409
    assert (await reserve(client, sku, other, 2)).status_code == 201
    replay = await reserve(client, sku, keyed, 2)
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert replay.json() == replies[0].json()
    counts = await stats(client, sku)
    assert counts["held"] == 7
    assert counts["oversell_count"] == 0


@local_only
@pytest.mark.parametrize("host", ["inventory-api", "inventory-attach"])
async def test_single_sku_contention(client, host):
    sku, users = await seed(client, stock=17, users=80)
    results = await burst(sku, users, host)
    assert sum(r.status_code == 409 for r in results) == 63
    grants = [r.json()["reservation_id"] for r in results if r.status_code == 201]
    assert len(set(grants)) == 17
    counts = await stats(client, sku)
    assert counts["available"] == counts["oversell_count"] == 0
    assert counts["held"] == 17


async def checkout(client, user, reservation, key):
    return await client.post(
        f"{CHECKOUT}/checkout",
        json={"reservation_id": reservation},
        headers={**user, "Idempotency-Key": key},
    )


async def callback(client, order, amount=None, event_id=None):
    payload = {
        "event_id": event_id or str(uuid4()),
        "type": "payment.succeeded",
        "order_id": order["id"],
        "amount_paise": order["amount_paise"] if amount is None else amount,
    }
    return await signed_callback(client, payload)


async def signed_callback(client, payload):
    request = client.build_request("POST", f"{CHECKOUT}/payments/webhook", json=payload)
    request.headers["X-Signature"] = sign(
        SecretStr(os.environ["WEBHOOK_SECRET"]), request.content, int(time.time())
    )
    return await client.send(request)


async def wait_for_order(client, user, order, sku, expected):
    url = f"{CHECKOUT}/orders/{order['id']}"
    status, counts = None, {}
    for _ in range(100):
        response = await client.get(url, headers=user)
        status = response.raise_for_status().json()["status"]
        counts = await stats(client, sku)
        if status == expected and counts["held"] == 0:
            assert counts["oversell_count"] == 0
            assert counts["confirmed"] == int(expected == "CONFIRMED")
            assert counts["available"] == int(expected != "CONFIRMED")
            return
        await asyncio.sleep(0.2)
    pytest.fail(f"expected {expected}, got {status}, stock {counts}")


async def test_checkout(client):
    sku, (user, other) = await seed(client, users=2)
    reservation = (await reserve(client, sku, user)).raise_for_status().json()["reservation_id"]
    assert (await checkout(client, other, reservation, "other")).status_code == 404
    results = await asyncio.gather(
        *(checkout(client, user, reservation, k) for k in ["first"] * 5 + ["second"])
    )
    assert {r.status_code for r in results} == {201}
    assert len({r.json()["id"] for r in results}) == 1
    order = results[0].json()
    url = f"{CHECKOUT}/orders/{order['id']}"
    assert (await client.get(url, headers=other)).status_code == 404
    assert (await client.get(url)).status_code == 401
    assert (await checkout(client, user, str(uuid4()), "first")).status_code == 422
    assert (await client.post(f"{CHECKOUT}/payments/webhook", json={})).status_code == 401
    assert (await callback(client, order, amount=order["amount_paise"] + 1)).status_code == 409

    expected = os.getenv("EXPECTED_ORDER", "CONFIRMED")
    await wait_for_order(client, user, order, sku, expected)
    replay = await checkout(client, user, reservation, "first")
    assert replay.json()["id"] == order["id"]
    assert replay.headers["Idempotent-Replayed"] == "true"
    event_id = str(uuid4())
    for _ in range(2):
        assert (await callback(client, order, event_id=event_id)).status_code == 204
    await wait_for_order(client, user, order, sku, expected)


async def test_mixed_quantity_checkout(client):
    quantities = [1, 3, 2, 4] * 4
    stock = sum(quantities)
    sku, buyers = await seed(client, stock=stock, users=len(quantities))

    async def buy(user, qty):
        hold = (await reserve(client, sku, user, qty)).raise_for_status().json()
        rid = hold["reservation_id"]
        order = (await checkout(client, user, rid, rid)).raise_for_status().json()
        assert order["reservation_id"] == rid
        return order["id"]

    ids = await asyncio.gather(*(buy(u, q) for u, q in zip(buyers, quantities, strict=True)))
    assert len(set(ids)) == len(buyers)
    counts = {}
    for _ in range(100):
        counts = await stats(client, sku)
        if counts["confirmed"] == stock:
            assert counts["available"] == counts["held"] == counts["oversell_count"] == 0
            return
        await asyncio.sleep(0.2)
    pytest.fail(f"Unsettled stock {counts}")


async def test_capture_batch_validation(client):
    event = {
        "event_id": str(uuid4()),
        "type": "payment.succeeded",
        "order_id": str(uuid4()),
        "amount_paise": 100,
    }
    url = f"{CHECKOUT}/payments/webhook"
    assert (await client.post(url, json=[event])).status_code == 401
    for invalid in ([], [event] * 65):
        assert (await signed_callback(client, invalid)).status_code == 422
    for invalid in ([event], [event, event], [{**event, "type": "payment.failed"}]):
        response = await signed_callback(client, invalid)
        assert response.status_code == 409
        assert response.json()["code"] == "RETRY_SINGLE"


async def test_hold_expires(client):
    sku, (user,) = await seed(client)
    held = (await reserve(client, sku, user)).raise_for_status().json()
    counts = {}
    for _ in range(260):
        counts = await stats(client, sku)
        if counts["held"] == 0:
            break
        await asyncio.sleep(0.5)
    assert counts["available"] == 1
    result = await checkout(client, user, held["reservation_id"], "too-late")
    assert result.status_code == 409
    assert (await reserve(client, sku, user)).status_code == 201


CATALOG = (PUBLIC or "http://catalog-api:8000") + "/api"
NOTIFICATIONS = (PUBLIC or "http://notifier:8000") + "/api/notifications"


async def test_projection_and_notifications(client):
    # ETags cover the entire store. Other flows may still have events in flight.
    sku, (user, other) = await seed(client, users=2, store="flow-" + uuid4().hex)
    url = f"{CATALOG}/stores/{sku['store_id']}/products"

    async def listing(available):
        for _ in range(80):
            response = await client.get(url)
            for product in response.raise_for_status().json()["products"]:
                if product["product_id"] == sku["product_id"] and product["available"] == available:
                    return response.headers["etag"]
            await asyncio.sleep(0.1)
        pytest.fail(f"Projection never reached {available}")

    tag = await listing(1)
    assert (await client.get(url, headers={"If-None-Match": tag})).status_code == 304
    reservation = (await reserve(client, sku, user)).raise_for_status().json()["reservation_id"]
    assert await listing(0) != tag
    order = (await checkout(client, user, reservation, "catalog")).raise_for_status().json()
    await wait_for_order(client, user, order, sku, "CONFIRMED")
    for _ in range(80):
        response = await client.get(url.removesuffix("products") + "restock-suggestions")
        rows = response.raise_for_status().json()
        if any(row["product_id"] == sku["product_id"] and row["replenish"] == 4 for row in rows):
            break
        await asyncio.sleep(0.1)
    else:
        pytest.fail("Confirmed sale missing from velocity")
    events = []
    for _ in range(60):
        events = (
            (await client.get(NOTIFICATIONS, headers=user))
            .raise_for_status()
            .json()["notifications"]
        )
        if events:
            break
        await asyncio.sleep(0.1)
    assert [(e["type"], e["order_id"]) for e in events] == [("order.confirmed", order["id"])]
    assert not (await client.get(NOTIFICATIONS, headers=other)).json()["notifications"]
    assert (await client.get(NOTIFICATIONS)).status_code == 401


async def burst(sku, users, host="inventory-api"):
    # Establish the sockets before the burst so DNS and pool setup cannot spread it over seconds.
    sockets = await asyncio.gather(*(asyncio.open_connection(host, 8000) for _ in users))
    body = json.dumps({**sku, "qty": 1}).encode()

    async def respond(reader, writer, user):
        writer.write(
            (
                f"POST /api/cart/reserve HTTP/1.1\r\nHost: {host}\r\n"
                f"Authorization: {user['Authorization']}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            ).encode()
            + body
        )
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
        content = await reader.read()
        writer.close()
        await writer.wait_closed()
        line, *headers = head.decode().strip().splitlines()
        return httpx.Response(
            int(line.split()[1]), content=content, headers=dict(h.split(": ", 1) for h in headers)
        )

    return await asyncio.gather(
        *(respond(r, w, u) for (r, w), u in zip(sockets, users, strict=True))
    )


@local_only
@pytest.mark.parametrize("host", ["inventory-api", "inventory-attach"])
async def test_flash_waiting_room(client, host):
    sku = {"store_id": "queue-ಬೆಂಗಳೂರು", "product_id": uuid4().hex}
    seeded = await client.post(
        f"{INVENTORY}/eval/setup", json={**sku, "stock": 120, "users": 120, "flash": True}
    )
    users = [
        {"Authorization": "Bearer " + u["token"]} for u in seeded.raise_for_status().json()["users"]
    ]
    results = await burst(sku, users, host)
    waiting = [
        (int(r.headers["X-Queue-Position"]), user)
        for r, user in zip(results, users, strict=True)
        if r.status_code == 429
    ]
    waiting.sort(key=lambda item: item[0])
    assert [position for position, _ in waiting] == list(range(1, 71))
    assert all(
        r.status_code == 201
        or (
            r.status_code == 429
            and int(r.headers["Retry-After"]) == 1 + (int(r.headers["X-Queue-Position"]) - 1) // 50
        )
        for r in results
    )
    # Switch implementations. A retry must retain its original rank across the boundary.
    other = "inventory-attach" if host == "inventory-api" else "inventory-api"
    await asyncio.sleep(1.1)
    tail, head = await burst(sku, [waiting[-1][1], waiting[0][1]], other)
    assert tail.status_code == 429
    assert int(tail.headers["X-Queue-Position"]) in (69, 70)
    assert head.status_code == 201
    counts = await stats(client, sku)
    assert counts["held"] == 51
    assert counts["oversell_count"] == 0


@local_only
@pytest.mark.parametrize("host", ["inventory-api", "inventory-attach"])
async def test_user_limit(client, host):
    sku, (user,) = await seed(client, stock=90)
    results = await burst(sku, [user] * 80, host)
    limited = [r for r in results if r.status_code == 429]
    assert limited
    assert all(r.headers.get("Retry-After") for r in limited)
    await asyncio.sleep(1.1)
    assert (await reserve(client, sku, user)).status_code == 201


async def test_gateway(client):
    gateway = PUBLIC or "http://gateway"
    assert (await client.get(gateway + "/healthz")).status_code == 200
    assert (await client.get(gateway + "/grafana/api/health")).status_code == 200
    incident = await client.post(gateway + "/api/ops/ask", json={"question": "Checkout errors?"})
    assert incident.status_code == 401
    assert (await client.post(gateway + "/internal/reservations/x/attach")).status_code == 404
    headers = {"Origin": os.getenv("TEST_ORIGIN", "http://localhost:3000")}
    cors = await client.options(gateway + "/api/checkout", headers=headers)
    assert cors.status_code == 204
    assert cors.headers["access-control-allow-origin"] == headers["Origin"]
    assert (
        "access-control-allow-origin"
        not in (
            await client.options(
                gateway + "/api/checkout", headers={"Origin": "https://untrusted.invalid"}
            )
        ).headers
    )
    assert len((await client.get(gateway + "/docs/events.json")).json()["events"]) == 17
    for service in ("catalog", "inventory", "checkout", "payment-mock", "notifier", "ops-copilot"):
        contract = (await client.get(f"{gateway}/docs/{service}.json")).json()
        assert contract["openapi"].startswith("3.")


@local_only
async def test_monitoring(client: httpx.AsyncClient):
    gateway = os.getenv("TEST_MONITOR_GATEWAY", "http://gateway").rstrip("/")
    correlation = uuid4().hex
    response = await client.post(
        f"{gateway}/api/checkout",
        json={"reservation_id": str(uuid4())},
        headers={"X-Correlation-ID": correlation, "Authorization": "Bearer invalid"},
    )
    assert response.status_code == 401
    assert response.headers["X-Correlation-ID"] == correlation
    assert (await client.get(f"{gateway}/grafana/api/health")).status_code == 200
    query = (
        'sum(http_requests_total{component="checkout-ingress",route="/api/checkout",'
        'status="401"}) > 0'
    )
    for _ in range(30):
        samples = (
            (await client.get("http://prometheus:9090/api/v1/query", params={"query": query}))
            .raise_for_status()
            .json()["data"]["result"]
        )
        logs = (
            (
                await client.get(
                    "http://loki:3100/loki/api/v1/query_range",
                    params={
                        "query": f'{{service="checkout"}} |= "{correlation}" '
                        '| json | code="UNAUTHENTICATED"'
                    },
                )
            )
            .raise_for_status()
            .json()
        )
        if samples and logs["data"]["result"]:
            return
        await asyncio.sleep(1)
    pytest.fail("Missing HTTP error metric or correlated log")
