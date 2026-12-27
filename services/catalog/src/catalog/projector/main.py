import asyncio
import signal
from datetime import UTC, datetime

from prometheus_client import Histogram

from common.db import Database
from common.events import (
    EVENT_REGISTRY,
    InventoryEventData,
    ProductUpserted,
    ReservationConfirmed,
    StockAdjusted,
    StockSold,
    StoreUpserted,
)
from common.kafka.consumer import ConsumedEvent, Subscription
from common.logging import configure_logging
from common.metrics import start_metrics_server
from common.subscriber import subscribe
from common.worker import WorkerSettings

TYPES = frozenset(
    name
    for name, spec in EVENT_REGISTRY.items()
    if issubclass(spec.model, (InventoryEventData, ProductUpserted, StoreUpserted))
)
lag = Histogram(
    "catalog_projection_seconds",
    "Event to committed read model",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30),
)


def stock_args(envelope):
    data = envelope.data
    snapshot = (
        data.store_id,
        data.product_id,
        data.stock.available,
        data.stock.version,
        data.is_flash if isinstance(data, StockAdjusted) else None,
    )
    if isinstance(data, StockSold):
        for sale in data.sales:
            yield (*snapshot, sale.reservation_id, sale.qty, envelope.time)
    elif isinstance(data, ReservationConfirmed):
        yield (*snapshot, data.reservation_id, data.qty, envelope.time)
    else:
        yield (*snapshot, None, None, envelope.time)


async def project(db: Database, envelope, rest=()):
    data = envelope.data
    async with db.acquire() as conn:
        if isinstance(data, (StoreUpserted, ProductUpserted)):
            # Each key belongs to one metadata type. Preserve order within both lists.
            stores = []
            products = []
            for item in (envelope, *rest):
                value, version = item.data, item.aggregate_version
                if isinstance(value, StoreUpserted):
                    stores.append((value.store_id, value.lat, value.lon, version))
                elif isinstance(value, ProductUpserted):
                    products.append((value.product_id, value.name, value.price_paise, version))
                else:
                    raise ValueError("Unexpected catalog event")
            async with conn.transaction():
                if stores:
                    await conn.executemany(
                        """INSERT INTO locations VALUES ($1,$2,$3,$4)
                           ON CONFLICT(store_id) DO UPDATE SET lat=excluded.lat,lon=excluded.lon,
                             version=excluded.version WHERE locations.version<excluded.version""",
                        stores,
                    )
                if products:
                    await conn.executemany(
                        """INSERT INTO products VALUES ($1,$2,$3,$4)
                           ON CONFLICT(product_id) DO UPDATE SET name=excluded.name,
                             price_paise=excluded.price_paise,version=excluded.version
                           WHERE products.version<excluded.version""",
                        products,
                    )
        elif isinstance(data, InventoryEventData):
            rows = [row for item in (envelope, *rest) for row in stock_args(item)]
            # Within the atomic batch, intermediate stock versions are not visible.
            # Preserve the first snapshot at an equal version, and keep every
            # confirmed sale even when its stock snapshot is stale.
            if len(rows) > 1 and all(row[4] is None for row in rows):
                stores, products, available, versions, _, sales, quantities, times = zip(
                    *rows, strict=True
                )
                await conn.execute(
                    """WITH incoming AS (
                         SELECT * FROM unnest($1::text[], $2::text[], $3::int[],
                           $4::bigint[], $5::uuid[], $6::int[], $7::timestamptz[])
                           WITH ORDINALITY AS e(store_id,product_id,available,version,
                             reservation_id,qty,sold_at,ordinal)
                       ), sold AS (
                         INSERT INTO sales
                         SELECT reservation_id,store_id,product_id,qty,sold_at
                         FROM incoming WHERE reservation_id IS NOT NULL ORDER BY ordinal
                         ON CONFLICT DO NOTHING
                       ), latest AS (
                         SELECT DISTINCT ON (store_id,product_id)
                           store_id,product_id,available,version
                         FROM incoming ORDER BY store_id,product_id,version DESC,ordinal
                       )
                       INSERT INTO stock
                       SELECT store_id,product_id,available,version,false FROM latest
                       ORDER BY store_id,product_id
                       ON CONFLICT(store_id,product_id) DO UPDATE SET
                         available=excluded.available,version=excluded.version
                       WHERE stock.version<excluded.version""",
                    stores,
                    products,
                    available,
                    versions,
                    sales,
                    quantities,
                    times,
                )
                return
            # Reseed releases and stock.adjusted may share the same version.
            await conn.executemany(
                """WITH sold AS (
                     INSERT INTO sales SELECT $6,$1,$2,$7,$8 WHERE $6::uuid IS NOT NULL
                     ON CONFLICT DO NOTHING
                   )
                   INSERT INTO stock VALUES ($1,$2,$3,$4,coalesce($5,false))
                   ON CONFLICT(store_id,product_id) DO UPDATE SET
                     available=excluded.available,version=excluded.version,
                     is_flash=coalesce($5,stock.is_flash)
                   WHERE stock.version<excluded.version OR
                     (stock.version=excluded.version AND $5 IS NOT NULL
                      AND stock.is_flash<>$5)""",
                rows,
            )


async def main():
    settings = WorkerSettings()  # pyright: ignore[reportCallIssue]
    configure_logging("catalog-projector", settings.log_level)
    start_metrics_server(settings.metrics_port)
    db = await Database.open(
        settings, application_name="catalog-projector", acquire_timeout_s=30, stateless=True
    )
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)

    async def handle(event: ConsumedEvent):
        await project(db, event.envelope)
        lag.observe(max(0, (datetime.now(UTC) - event.envelope.time).total_seconds()))

    async def batch(group: list[ConsumedEvent]):
        first = group[0].envelope
        await project(db, first, (event.envelope for event in group[1:]))
        now = datetime.now(UTC)
        for event in group:
            lag.observe(max(0, (now - event.envelope.time).total_seconds()))

    try:
        async with subscribe(
            settings.kafka_bootstrap_servers,
            "catalog-projector",
            Subscription(TYPES, handle, batch=batch, mixed_batch=True),
        ) as task:
            waiter = asyncio.create_task(stop.wait())
            await asyncio.wait([waiter, task], return_when=asyncio.FIRST_COMPLETED)
            waiter.cancel()
    finally:
        await db.close()


def run() -> None:
    asyncio.run(main())
