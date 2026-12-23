import asyncio
import time
from contextlib import asynccontextmanager

import orjson
import xxhash
from fastapi import FastAPI, Request, Response
from prometheus_client import Counter
from pydantic import BaseModel, Field

from common.app import create_app, create_router, readiness
from common.db import Database, DatabaseSettings
from common.server import serve

router = create_router()
requests = Counter("catalog_reads", "Store listing source", ["source"])


class Settings(DatabaseSettings):
    l1_ttl_ms: int = Field(default=1000, ge=0)


class Product(BaseModel):
    product_id: str
    name: str
    price_paise: int
    available: int
    version: int
    is_flash: bool


class Listing(BaseModel):
    store_id: str
    products: list[Product]


class Listings:
    def __init__(self, db: Database, ttl: float):
        self.db = db
        self.ttl = ttl
        self.cache: dict[str, tuple[float, bytes, str]] = {}
        self.locks = [asyncio.Lock() for _ in range(128)]
        self.generation = [0] * 128

    def invalidate(self, conn, pid, channel, store):
        if store:
            self.cache.pop(store, None)
            self.generation[hash(store) % 128] += 1
        else:
            self.cache.clear()
            self.generation = [v + 1 for v in self.generation]

    async def read(self, store: str):
        slot = hash(store) % 128
        async with self.locks[slot]:
            cached = self.cache.get(store)
            if cached and cached[0] > time.monotonic():
                requests.labels("memory").inc()
                return cached[1], cached[2]
            requests.labels("postgres").inc()
            generation = self.generation[slot]
            async with self.db.acquire() as conn:
                rows = await conn.fetch(
                    """SELECT product_id,name,price_paise,available,s.version,is_flash
                       FROM stock s JOIN products USING(product_id)
                       WHERE store_id=$1 ORDER BY product_id""",
                    store,
                )
            body = orjson.dumps({"store_id": store, "products": [dict(row) for row in rows]})
            tag = 'W/"' + xxhash.xxh3_128_hexdigest(body) + '"'
            # An invalidation during SELECT must prevent stale repopulation.
            if rows and generation == self.generation[slot]:
                if len(self.cache) >= 2048:
                    self.cache.pop(next(iter(self.cache)))
                self.cache[store] = (time.monotonic() + self.ttl, body, tag)
            return body, tag


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()  # pyright: ignore[reportCallIssue]
    db = await Database.open(settings, application_name="catalog-api")
    readiness(app).add("postgres", db.ping)
    listings = Listings(db, settings.l1_ttl_ms / 1000)
    app.state.listings = listings
    try:
        async with db.acquire() as listener:
            await listener.add_listener("listing_changed", listings.invalidate)
            try:
                yield
            finally:
                if not listener.is_closed():
                    await listener.remove_listener("listing_changed", listings.invalidate)
    finally:
        await db.close()


@router.get(
    "/api/stores/{storeId}/products",
    response_model=Listing,
    responses={304: {"description": "Unchanged"}},
)
async def products(storeId: str, request: Request):
    body, tag = await request.app.state.listings.read(storeId)
    headers = {"ETag": tag, "Cache-Control": "no-cache"}
    tags = request.headers.get("if-none-match", "").split(",")
    if any(t.strip() in ("*", tag, tag[2:]) for t in tags):
        return Response(status_code=304, headers=headers)
    return Response(body, media_type="application/json", headers=headers)


app = create_app("catalog", [router], lifespan, title="Catalog")


def run() -> None:
    serve("catalog.api.main:app")
