import asyncio
import time
from contextlib import asynccontextmanager

import orjson
import xxhash
from fastapi import FastAPI, Query, Request, Response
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
        # Hits need no lock. Invalidation removes the entry before any later read.
        cached = self.cache.get(store)
        if cached and cached[0] > time.monotonic():
            requests.labels("memory").inc()
            return cached[1], cached[2]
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
    db = await Database.open(settings, application_name="catalog-api", stateless=True)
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


class Nearby(BaseModel):
    store_id: str
    distance_km: float
    available: int


@router.get("/api/stores/{storeId}/nearest")
async def nearest(
    storeId: str, product_id: str, request: Request, qty: int = Query(1, ge=1)
) -> Nearby | None:
    """Closest other store to the selected branch. Reserve there to secure stock."""
    async with request.app.state.listings.db.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT b.store_id, available, 6371*acos(least(1,greatest(-1,
              sin(radians(a.lat))*sin(radians(b.lat))+
              cos(radians(a.lat))*cos(radians(b.lat))*cos(radians(a.lon-b.lon))
            ))) AS distance_km
            FROM locations a JOIN locations b ON a.store_id<>b.store_id
            JOIN stock s ON s.store_id=b.store_id
            WHERE a.store_id=$1 AND product_id=$2 AND available >= $3
              AND (a.lat<>0 OR a.lon<>0) AND (b.lat<>0 OR b.lon<>0)
            ORDER BY distance_km,b.store_id LIMIT 1""",
            storeId,
            product_id,
            qty,
        )
        return Nearby(**row) if row else None


class Suggestion(BaseModel):
    product_id: str
    name: str
    sold_15m: int
    available: int
    replenish: int


@router.get("/api/stores/{storeId}/restock-suggestions")
async def suggestions(storeId: str, request: Request) -> list[Suggestion]:
    """Units needed for the next hour at the last 15 minutes' confirmed sales rate."""
    async with request.app.state.listings.db.acquire() as conn:
        rows = await conn.fetch(
            """
          WITH demand AS (
            SELECT product_id,sum(qty) sold_15m FROM sales
            WHERE store_id=$1 AND sold_at>now()-interval '15 minutes' GROUP BY product_id
          )
          SELECT product_id,name,sold_15m,available,4*sold_15m-available replenish
          FROM demand JOIN stock USING(product_id) JOIN products USING(product_id)
          WHERE store_id=$1 AND 4*sold_15m>available ORDER BY replenish DESC,product_id""",
            storeId,
        )
        return [Suggestion(**row) for row in rows]


app = create_app("catalog", [router], lifespan, title="Catalog")


def run() -> None:
    serve("catalog.api.main:app")
