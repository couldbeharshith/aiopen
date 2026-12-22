import asyncio
from typing import Final

from common.db import Database
from common.logging import get_logger

SWEEP_INTERVAL_S: Final = 0.5
SWEEP_BATCH: Final = 500

_EXPIRE = "SELECT reservation_id FROM inventory.expire_due($1)"

log = get_logger()


class ExpirySweeper:
    """Expires due reservations in batches; SKIP LOCKED lets workers overlap."""

    def __init__(self, db: Database) -> None:
        self._db = db

    async def sweep_once(self) -> int:
        async with self._db.transaction() as conn:
            rows = await conn.fetch(_EXPIRE, SWEEP_BATCH)
        return len(rows)

    async def run(self) -> None:
        while True:
            try:
                expired = await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning("sweeper.failed", exc_info=True)
                expired = 0
            if expired:
                log.info("sweeper.expired", count=expired)
            if expired < SWEEP_BATCH:
                await asyncio.sleep(SWEEP_INTERVAL_S)
