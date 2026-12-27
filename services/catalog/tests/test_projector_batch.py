from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from testcontainers.community.postgres import PostgresContainer

from catalog.projector.main import project
from common.db import Database
from common.events import (
    ReservationConfirmed,
    ReservationCreated,
    Sale,
    StockAdjusted,
    StockHeld,
    StockSnapshot,
    StockSold,
    make_envelope,
)


def stock(version: int, available: int) -> StockSnapshot:
    return StockSnapshot(
        total=100,
        available=available,
        held=0,
        confirmed=100 - available,
        version=version,
        epoch=1,
    )


def adjustment(version: int, available: int, flash: bool):
    return make_envelope(
        StockAdjusted(
            store_id="a",
            product_id="p",
            stock=stock(version, available),
            reason="seed",
            is_flash=flash,
        ),
        source="inventory",
    )


def reserved(version: int, available: int):
    return make_envelope(
        ReservationCreated(
            store_id="a",
            product_id="p",
            stock=stock(version, available),
            reservation_id=uuid4(),
            user_id=uuid4(),
            qty=1,
            expires_at=datetime(2026, 12, 25, tzinfo=UTC),
        ),
        source="inventory",
    )


def confirmed(store: str, version: int, available: int, reservation: UUID, qty: int):
    return make_envelope(
        ReservationConfirmed(
            store_id=store,
            product_id="p",
            stock=stock(version, available),
            reservation_id=reservation,
            order_id=uuid4(),
            user_id=uuid4(),
            qty=qty,
            rereserved=False,
        ),
        source="inventory",
        time=datetime(2026, 12, 25, tzinfo=UTC),
    )


async def rows(db: Database):
    async with db.acquire() as conn:
        return (
            await conn.fetch("SELECT * FROM stock ORDER BY store_id,product_id"),
            await conn.fetch("SELECT * FROM sales ORDER BY reservation_id"),
        )


@pytest.fixture
def postgres_url() -> Iterator[str]:
    with PostgresContainer("postgres:18.7", driver=None) as postgres:
        yield postgres.get_connection_url()


@pytest.fixture
def migration_sql() -> list[str]:
    migrations = Path(__file__).resolve().parents[1] / "migrations"
    return [
        migration.read_text().split("-- migrate:down")[0]
        for migration in sorted(migrations.glob("*.sql"))
    ]


@pytest.mark.integration
async def test_stock_batch_matches_sequential_replay(postgres_url: str, migration_sql: list[str]):
    pool = await asyncpg.create_pool(postgres_url, min_size=1, max_size=2)
    db = Database(pool, acquire_timeout_s=10)
    try:
        async with db.acquire() as conn:
            for migration in migration_sql:
                await conn.execute(migration)

        duplicate = uuid4()
        initial = adjustment(1, 100, True)
        held = StockHeld(
            store_id="a",
            product_id="p",
            stock=StockSnapshot(total=100, available=80, held=20, confirmed=0, version=3, epoch=1),
            units=10,
            count=5,
        )
        holds = [reserved(2, 90), make_envelope(held, source="inventory")]
        sold = StockSold(
            store_id="a",
            product_id="p",
            stock=stock(4, 7),
            sales=[
                Sale(
                    reservation_id=reservation,
                    order_id=uuid4(),
                    user_id=uuid4(),
                    qty=qty,
                    amount_paise=100 * qty,
                    correlation_id="checkout",
                    payment_event_id=uuid4(),
                )
                for reservation, qty in [(duplicate, 2), (uuid4(), 1)]
            ],
        )
        group = [
            make_envelope(sold, source="inventory"),
            confirmed("a", 2, 8, uuid4(), 3),
            confirmed("a", 4, 6, uuid4(), 1),
            confirmed("b", 9, 4, uuid4(), 4),
            confirmed("a", 3, 5, duplicate, 9),
        ]
        adjustments = [adjustment(5, 10, False), adjustment(5, 11, True)]

        await project(db, initial)
        for event in holds + group + adjustments:
            await project(db, event)
        expected = await rows(db)

        async with db.acquire() as conn:
            await conn.execute("TRUNCATE stock,sales")

        await project(db, initial)
        # Reservation batches have no sales; all reservation IDs and quantities
        # passed to the sales CTE are NULL.
        await project(db, holds[0], holds[1:])
        stock_only, no_sales = await rows(db)
        assert [tuple(row) for row in stock_only] == [("a", "p", 80, 3, True)]
        assert not no_sales
        await project(db, group[0], group[1:])
        before = await rows(db)
        assert [tuple(row) for row in before[0]] == [
            ("a", "p", 7, 4, True),
            ("b", "p", 4, 9, False),
        ]
        assert len(before[1]) == 5
        assert sum(row["qty"] for row in before[1]) == 11

        # StockAdjusted shares versions at reseed; fallback preserves
        # equal-version flash flips, and replay must not duplicate sales.
        await project(db, adjustments[0], adjustments[1:])
        await project(db, group[0], group[1:])
        assert await rows(db) == expected
        assert [tuple(row) for row in expected[0]] == [
            ("a", "p", 11, 5, True),
            ("b", "p", 4, 9, False),
        ]
    finally:
        await db.close()
