"""Run inside the Compose network with EVAL_ENABLED=true."""

import asyncio
from uuid import uuid4

import httpx
import pytest

INVENTORY = "http://inventory-api:8000/api"
CHECKOUT = "http://checkout-api:8000/api"


@pytest.fixture
async def client():
    async with httpx.AsyncClient(timeout=10) as http:
        yield http


async def seed(client, stock=1, users=1):
    sku = {"store_id": "flow", "product_id": uuid4().hex}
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


async def test_single_sku_contention(client):
    sku, users = await seed(client, stock=17, users=80)
    results = await asyncio.gather(*(reserve(client, sku, u) for u in users))
    assert sum(r.status_code == 409 for r in results) == 63
    grants = [r.json()["reservation_id"] for r in results if r.status_code == 201]
    assert len(set(grants)) == 17
    counts = await stats(client, sku)
    assert counts["available"] == counts["oversell_count"] == 0
    assert counts["held"] == 17
