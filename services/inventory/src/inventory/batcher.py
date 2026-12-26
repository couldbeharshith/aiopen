import asyncio
import time
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from http import HTTPStatus
from typing import Self
from uuid import UUID

import asyncpg
from prometheus_client import Histogram

from common.context import current_correlation_id, current_trace_context
from common.db import Database, DatabaseOverloaded, DatabaseUnavailable
from common.logging import get_logger
from common.problems import ProblemError
from inventory.settings import InventorySettings

batch_size = Histogram(
    "reserve_batch_size", "Requests per SQL call", buckets=(1, 2, 4, 8, 16, 32, 64, 128, 256)
)

type Sku = tuple[str, str]

_RESERVE_BATCH = """
SELECT ord, outcome, reservation_id, qty, status::text AS status, expires_at,
       total, available, held, confirmed, version, epoch
FROM inventory.reserve_batch($1, $2, $3::interval, $4::uuid[], $5::integer[], NULL,
                             $6::text[], $7::text[], $8::text[])
"""
_UNKNOWN_SKU_CACHE_LIMIT = 10_000

_log = get_logger("inventory.batcher")


class ReserveOutcome(StrEnum):
    GRANTED = "GRANTED"
    REPLAY = "REPLAY"
    SOLD_OUT = "SOLD_OUT"
    LIMIT = "LIMIT"


@dataclass(frozen=True, slots=True)
class StockLevels:
    total: int
    available: int
    held: int
    confirmed: int
    version: int
    epoch: int


@dataclass(frozen=True, slots=True)
class ReserveResult:
    """Outcome of one reserve request; `stock` is None when the sold-out flag answered."""

    outcome: ReserveOutcome
    reservation_id: UUID | None = None
    qty: int | None = None
    status: str | None = None
    expires_at: datetime | None = None
    stock: StockLevels | None = None

    @property
    def reserved(self) -> bool:
        return self.outcome in (ReserveOutcome.GRANTED, ReserveOutcome.REPLAY)


FLAGGED_SOLD_OUT = ReserveResult(ReserveOutcome.SOLD_OUT)


class SkuNotFound(ProblemError):
    def __init__(self) -> None:
        super().__init__(HTTPStatus.NOT_FOUND, "NOT_FOUND", "Unknown store or product.")


def _consume_exception(future: asyncio.Future[ReserveResult]) -> None:
    if not future.cancelled():
        future.exception()


class _Entry:
    """One unique request in a lane; duplicate idempotency keys share it and its future."""

    __slots__ = (
        "abandoned",
        "correlation_id",
        "deadline",
        "dedupe_key",
        "dispatched",
        "future",
        "idempotency_key",
        "qty",
        "traceparent",
        "user_id",
        "waiters",
    )

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        user_id: UUID,
        qty: int,
        idempotency_key: str | None,
        deadline: float,
    ) -> None:
        trace = current_trace_context()
        self.user_id = user_id
        self.qty = qty
        self.idempotency_key = idempotency_key
        self.dedupe_key = None if idempotency_key is None else (user_id, idempotency_key)
        self.deadline = deadline
        self.correlation_id = current_correlation_id()
        self.traceparent = trace.traceparent if trace else None
        self.waiters = 1
        self.dispatched = False
        self.abandoned = False
        self.future: asyncio.Future[ReserveResult] = loop.create_future()
        self.future.add_done_callback(_consume_exception)

    def resolve(self, result: ReserveResult) -> None:
        if not self.future.done():
            self.future.set_result(result)

    def fail(self, exc: BaseException) -> None:
        if not self.future.done():
            self.future.set_exception(exc)


class _Lane:
    """Queue of one SKU; `task` drains it with at most one database call in flight."""

    __slots__ = ("by_key", "queue", "sku", "task")

    def __init__(self, sku: Sku) -> None:
        self.sku = sku
        self.queue: deque[_Entry] = deque()
        self.by_key: dict[tuple[UUID, str], _Entry] = {}
        self.task: asyncio.Task[None] | None = None

    def join(
        self,
        loop: asyncio.AbstractEventLoop,
        user_id: UUID,
        qty: int,
        idempotency_key: str | None,
        deadline: float,
    ) -> _Entry:
        if idempotency_key is not None:
            queued = self.by_key.get((user_id, idempotency_key))
            if queued is not None:
                queued.waiters += 1
                queued.deadline = max(queued.deadline, deadline)
                return queued
        entry = _Entry(loop, user_id, qty, idempotency_key, deadline)
        self.queue.append(entry)
        if entry.dedupe_key is not None:
            self.by_key[entry.dedupe_key] = entry
        return entry

    def leave(self, entry: _Entry) -> None:
        entry.waiters -= 1
        if entry.waiters > 0 or entry.dispatched or entry.future.done():
            return
        entry.abandoned = True
        if entry.dedupe_key is not None and self.by_key.get(entry.dedupe_key) is entry:
            del self.by_key[entry.dedupe_key]
        entry.future.cancel()


class ReserveBatcher:
    """Per-SKU opportunistic batching of reserve requests into `inventory.reserve_batch` calls.

    Each SKU has one queue and at most one database call in flight. A request on an idle SKU
    is sent at once; requests arriving meanwhile form the next batch (up to `max_batch_size`).
    Requests with the same user and idempotency key queued together share one entry. A request
    still queued when its queue budget runs out gets 429 `OVERLOADED`.

    Keyed retries must reach the replay lookup. For other calls the flag lasts for
    `sold_out_ttl_ms` after a batch left the SKU at
    zero or refused a request for stock: requests for more than the last seen `available` get
    `SOLD_OUT`. Unknown SKUs are remembered for the same time and raise `SkuNotFound` (404).
    """

    def __init__(
        self,
        db: Database,
        *,
        reservation_ttl_s: float,
        max_batch_size: int = 256,
        queue_budget_ms: int = 150,
        sold_out_ttl_ms: int = 250,
        call_timeout_ms: int = 2000,
    ) -> None:
        if max_batch_size < 1:
            raise ValueError("max_batch_size must be at least 1")
        self._db = db
        self._ttl = timedelta(seconds=reservation_ttl_s)
        self._max_batch_size = max_batch_size
        self._queue_budget_s = queue_budget_ms / 1000
        self._flag_ttl_s = sold_out_ttl_ms / 1000
        self._call_timeout_s = call_timeout_ms / 1000
        self._lanes: dict[Sku, _Lane] = {}
        self._sold_out: dict[Sku, tuple[float, int]] = {}
        self._unknown: dict[Sku, float] = {}
        self._closed = False

    @classmethod
    def from_settings(cls, db: Database, settings: InventorySettings) -> Self:
        return cls(
            db,
            reservation_ttl_s=settings.reservation_ttl_s,
            max_batch_size=settings.reserve_batch_max_size,
            queue_budget_ms=settings.queue_budget_ms,
            sold_out_ttl_ms=settings.sold_out_flag_ttl_ms,
            call_timeout_ms=settings.reserve_call_timeout_ms,
        )

    async def reserve(
        self,
        store_id: str,
        product_id: str,
        user_id: UUID,
        qty: int,
        idempotency_key: str | None = None,
    ) -> ReserveResult:
        """Reserve `qty` units of one SKU.

        Raises `SkuNotFound` (404), `DatabaseOverloaded` (429) or `DatabaseUnavailable` (503).
        """
        if qty < 1:
            raise ValueError("qty must be at least 1")
        if self._closed:
            raise DatabaseUnavailable()
        sku = (store_id, product_id)
        if self._is_unknown(sku):
            raise SkuNotFound()
        if idempotency_key is None and self._flag_refuses(sku, qty):
            return FLAGGED_SOLD_OUT

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._queue_budget_s
        lane = self._lanes.get(sku)
        if lane is None:
            lane = self._lanes[sku] = _Lane(sku)
        entry = lane.join(loop, user_id, qty, idempotency_key, deadline)
        if lane.task is None:
            lane.task = loop.create_task(self._drain(lane), name=f"reserve-batcher:{sku}")
        return await self._wait(lane, entry, deadline)

    def is_sold_out(self, store_id: str, product_id: str, qty: int = 1) -> bool:
        """True while the sold-out flag refuses `qty` units of the SKU without I/O."""
        return self._flag_refuses((store_id, product_id), qty)

    def forget(self, store_id: str, product_id: str) -> None:
        """Drop the SKU's sold-out flag and unknown mark, e.g. after a re-seed."""
        sku = (store_id, product_id)
        self._sold_out.pop(sku, None)
        self._unknown.pop(sku, None)

    async def aclose(self) -> None:
        """Refuse new requests and wait until every queued request has its answer."""
        self._closed = True
        tasks = [lane.task for lane in self._lanes.values() if lane.task is not None]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _wait(self, lane: _Lane, entry: _Entry, deadline: float) -> ReserveResult:
        budget = asyncio.timeout_at(deadline)
        try:
            async with budget:
                return await asyncio.shield(entry.future)
        except TimeoutError:
            if not budget.expired():
                raise
            if entry.dispatched or entry.future.done():
                return await asyncio.shield(entry.future)
            lane.leave(entry)
            raise DatabaseOverloaded() from None
        except asyncio.CancelledError:
            lane.leave(entry)
            raise

    async def _drain(self, lane: _Lane) -> None:
        loop = asyncio.get_running_loop()
        try:
            while lane.queue:
                # Coalesce arrivals before competing with confirmations for the SKU lock.
                if len(lane.queue) < 8:
                    await asyncio.sleep(0.006)
                batch = self._take_batch(lane, loop.time())
                if batch:
                    await self._execute(lane.sku, batch)
        finally:
            lane.task = None
            for entry in lane.queue:
                entry.fail(DatabaseUnavailable())
            lane.queue.clear()
            lane.by_key.clear()
            if self._lanes.get(lane.sku) is lane:
                del self._lanes[lane.sku]

    def _take_batch(self, lane: _Lane, now: float) -> list[_Entry]:
        batch: list[_Entry] = []
        unknown = self._is_unknown(lane.sku)
        while lane.queue and len(batch) < self._max_batch_size:
            entry = lane.queue.popleft()
            if entry.abandoned:
                continue
            if entry.dedupe_key is not None and lane.by_key.get(entry.dedupe_key) is entry:
                del lane.by_key[entry.dedupe_key]
            if unknown:
                entry.fail(SkuNotFound())
            elif entry.idempotency_key is None and self._flag_refuses(lane.sku, entry.qty):
                entry.resolve(FLAGGED_SOLD_OUT)
            elif entry.deadline <= now:
                entry.fail(DatabaseOverloaded())
            else:
                entry.dispatched = True
                batch.append(entry)
        return batch

    async def _execute(self, sku: Sku, batch: list[_Entry]) -> None:
        try:
            batch_size.observe(len(batch))
            rows = await self._call(sku, batch)
        except asyncio.CancelledError:
            for entry in batch:
                entry.fail(DatabaseUnavailable())
            raise
        except (DatabaseOverloaded, DatabaseUnavailable) as exc:
            for entry in batch:
                error = type(exc)()
                error.__cause__ = exc.__cause__
                entry.fail(error)
            return
        except TimeoutError:
            _log.warning("inventory.reserve_batch_timeout", sku=":".join(sku), size=len(batch))
            for entry in batch:
                entry.fail(DatabaseUnavailable())
            return
        except Exception as exc:
            _log.exception("inventory.reserve_batch_failed", sku=":".join(sku), size=len(batch))
            for entry in batch:
                entry.fail(exc)
            return

        if not rows:
            self._remember_unknown(sku)
            for entry in batch:
                entry.fail(SkuNotFound())
            return
        if len(rows) != len(batch):
            error = RuntimeError(f"reserve_batch returned {len(rows)} rows for {len(batch)}")
            _log.error("inventory.reserve_batch_mismatch", sku=":".join(sku), size=len(batch))
            for entry in batch:
                entry.fail(error)
            return

        first = rows[0]
        stock = StockLevels(
            total=first["total"],
            available=first["available"],
            held=first["held"],
            confirmed=first["confirmed"],
            version=first["version"],
            epoch=first["epoch"],
        )
        results = [
            ReserveResult(
                outcome=ReserveOutcome(row["outcome"]),
                reservation_id=row["reservation_id"],
                qty=row["qty"],
                status=row["status"],
                expires_at=row["expires_at"],
                stock=stock,
            )
            for row in rows
        ]
        refused = any(result.outcome is ReserveOutcome.SOLD_OUT for result in results)
        self._record_stock(sku, stock, refused=refused)
        for entry, result in zip(batch, results, strict=True):
            entry.resolve(result)

    async def _call(self, sku: Sku, batch: Sequence[_Entry]) -> list[asyncpg.Record]:
        keys = [entry.idempotency_key for entry in batch]
        async with self._db.acquire() as conn:
            return await conn.fetch(
                _RESERVE_BATCH,
                sku[0],
                sku[1],
                self._ttl,
                [entry.user_id for entry in batch],
                [entry.qty for entry in batch],
                keys if any(key is not None for key in keys) else None,
                [entry.correlation_id for entry in batch],
                [entry.traceparent for entry in batch],
                timeout=self._call_timeout_s,
            )

    def _flag_refuses(self, sku: Sku, qty: int) -> bool:
        flag = self._sold_out.get(sku)
        if flag is None:
            return False
        until, available = flag
        if time.monotonic() >= until:
            del self._sold_out[sku]
            return False
        return qty > available

    def _record_stock(self, sku: Sku, stock: StockLevels, *, refused: bool) -> None:
        if self._flag_ttl_s > 0 and (refused or stock.available == 0):
            self._sold_out[sku] = (time.monotonic() + self._flag_ttl_s, stock.available)
        else:
            self._sold_out.pop(sku, None)

    def _is_unknown(self, sku: Sku) -> bool:
        until = self._unknown.get(sku)
        if until is None:
            return False
        if time.monotonic() < until:
            return True
        del self._unknown[sku]
        return False

    def _remember_unknown(self, sku: Sku) -> None:
        if self._flag_ttl_s <= 0:
            return
        now = time.monotonic()
        if len(self._unknown) >= _UNKNOWN_SKU_CACHE_LIMIT:
            self._unknown = {key: until for key, until in self._unknown.items() if until > now}
            if len(self._unknown) >= _UNKNOWN_SKU_CACHE_LIMIT:
                self._unknown.clear()
        self._unknown[sku] = now + self._flag_ttl_s
