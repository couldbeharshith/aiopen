from unittest.mock import AsyncMock

import pytest

from common.db import Database


@pytest.mark.unit
async def test_reset_timeout_preserves_successful_transaction_result():
    pool = AsyncMock()
    pool.release.side_effect = TimeoutError
    db = Database(pool, acquire_timeout_s=0.15)
    async with db.acquire() as conn:
        await conn.execute("SELECT 1")
    pool.acquire.assert_awaited_once_with(timeout=0.15)
    pool.release.assert_awaited_once_with(conn, timeout=5.0)
