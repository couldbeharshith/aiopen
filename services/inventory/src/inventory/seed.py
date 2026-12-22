import asyncio
from dataclasses import dataclass
from http import HTTPStatus

import asyncpg
from asyncpg import exceptions as pg_errors

from common.context import current_correlation_id, current_trace_context
from common.db import Database, DatabaseUnavailable
from common.problems import ProblemError
from inventory.batcher import StockLevels

SEED_ATTEMPTS = 5
SEED_RETRY_BASE_S = 0.02
SEED_CALL_TIMEOUT_S = 10.0

_SEED = """
SELECT released, total, available, held, confirmed, version, epoch
FROM inventory.seed_sku($1, $2, $3, $4, $5, $6, $7, $8)
"""

_STATS = """
SELECT i.total, i.available, i.held, i.confirmed, i.version, i.epoch,
       coalesce(r.active_qty, 0)::bigint AS active_qty,
       coalesce(r.confirmed_qty, 0)::bigint AS confirmed_qty,
       coalesce(r.active_count, 0)::bigint AS active_count
FROM inventory i
LEFT JOIN LATERAL (
  SELECT sum(r.qty) FILTER (WHERE r.status IN ('HELD', 'PENDING_PAYMENT')) AS active_qty,
         sum(r.qty) FILTER (WHERE r.status = 'CONFIRMED') AS confirmed_qty,
         count(*) FILTER (WHERE r.status IN ('HELD', 'PENDING_PAYMENT')) AS active_count
  FROM reservations r
  WHERE r.store_id = i.store_id AND r.product_id = i.product_id AND r.epoch = i.epoch
    AND r.status IN ('HELD', 'PENDING_PAYMENT', 'CONFIRMED')
) r ON true
WHERE i.store_id = $1 AND i.product_id = $2
"""

_LOCK_CONFLICTS = (pg_errors.LockNotAvailableError, pg_errors.DeadlockDetectedError)


class SeedBusy(ProblemError):
    def __init__(self) -> None:
        super().__init__(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "SEED_BUSY",
            "Concurrent stock changes kept the seed from completing. Retry shortly.",
            headers={"Retry-After": "1"},
        )


@dataclass(frozen=True, slots=True)
class SeedResult:
    released: int
    stock: StockLevels


@dataclass(frozen=True, slots=True)
class SkuStats:
    """Counters of one SKU plus quantities summed from its current-epoch reservation rows."""

    stock: StockLevels
    active_qty: int
    confirmed_qty: int
    active_reservations: int

    @property
    def oversell_count(self) -> int:
        return max(0, self.active_qty + self.confirmed_qty - self.stock.total)


def _stock(row: asyncpg.Record) -> StockLevels:
    return StockLevels(
        total=row["total"],
        available=row["available"],
        held=row["held"],
        confirmed=row["confirmed"],
        version=row["version"],
        epoch=row["epoch"],
    )


async def seed_sku(
    db: Database,
    store_id: str,
    product_id: str,
    stock: int,
    *,
    is_flash: bool = False,
    per_user_limit: int | None = None,
    price_paise: int | None = None,
) -> SeedResult:
    """Run `inventory.seed_sku`, retrying lock conflicts with concurrent stock changes.

    Raises `SeedBusy` (503) when every attempt conflicted, `DatabaseUnavailable` (503) on a
    lost connection or a call slower than `SEED_CALL_TIMEOUT_S`, `DatabaseOverloaded` (429).
    """
    trace = current_trace_context()
    args = (
        store_id,
        product_id,
        stock,
        is_flash,
        per_user_limit,
        price_paise,
        current_correlation_id(),
        trace.traceparent if trace else None,
    )
    attempt = 1
    while True:
        try:
            async with db.acquire() as conn:
                row = await conn.fetchrow(_SEED, *args, timeout=SEED_CALL_TIMEOUT_S)
            break
        except _LOCK_CONFLICTS:
            if attempt >= SEED_ATTEMPTS:
                raise SeedBusy() from None
        except TimeoutError:
            raise DatabaseUnavailable() from None
        await asyncio.sleep(SEED_RETRY_BASE_S * 2 ** (attempt - 1))
        attempt += 1
    if row is None:
        raise RuntimeError("seed_sku returned no row")
    return SeedResult(released=row["released"], stock=_stock(row))


async def sku_stats(db: Database, store_id: str, product_id: str) -> SkuStats | None:
    """Stats of one SKU in one snapshot, or None for an unknown SKU."""
    async with db.acquire() as conn:
        row = await conn.fetchrow(_STATS, store_id, product_id)
    if row is None:
        return None
    return SkuStats(
        stock=_stock(row),
        active_qty=row["active_qty"],
        confirmed_qty=row["confirmed_qty"],
        active_reservations=row["active_count"],
    )
