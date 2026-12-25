import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Literal, Self

import asyncpg
import orjson
from asyncpg import exceptions as pg_errors
from asyncpg.pool import PoolConnectionProxy
from pydantic import Field, SecretStr

from common.logging import get_logger
from common.problems import ProblemError
from common.settings import ServiceSettings

type Connection = asyncpg.Connection[asyncpg.Record] | PoolConnectionProxy[asyncpg.Record]
type Pool = asyncpg.Pool[asyncpg.Record]
type IsolationLevel = Literal["read_committed", "repeatable_read", "serializable"]

_JSONB_VERSION = b"\x01"
_CONNECTION_ERRORS = (
    OSError,
    pg_errors.PostgresConnectionError,
    pg_errors.CannotConnectNowError,
    pg_errors.AdminShutdownError,
    pg_errors.CrashShutdownError,
    pg_errors.TooManyConnectionsError,
)


class DatabaseSettings(ServiceSettings):
    """Base settings for services that own a Postgres database (`DATABASE_URL`, pool, budget)."""

    database_url: SecretStr
    db_pool_min_size: int = Field(default=2, ge=0)
    db_pool_max_size: int = Field(default=20, ge=1)
    queue_budget_ms: int = Field(default=150, gt=0)


class DatabaseOverloaded(ProblemError):
    """No pool connection became free within the queue budget; the request is shed."""

    def __init__(self) -> None:
        super().__init__(
            HTTPStatus.TOO_MANY_REQUESTS,
            "OVERLOADED",
            "The service is at capacity. Retry shortly.",
            headers={"Retry-After": "1"},
        )


class DatabaseUnavailable(ProblemError):
    """The database connection failed or was lost."""

    def __init__(self) -> None:
        super().__init__(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "DATABASE_UNAVAILABLE",
            "The database is unavailable. Retry shortly.",
            headers={"Retry-After": "2"},
        )


def is_connection_error(exc: BaseException) -> bool:
    """True for a failed or lost database connection (a transient error for consumers)."""
    if isinstance(exc, DatabaseUnavailable):
        return True
    return isinstance(exc, _CONNECTION_ERRORS) and not isinstance(exc, TimeoutError)


def _is_lost(conn: Connection, exc: Exception) -> bool:
    """Client-side errors from using a connection the server has already dropped."""
    if not isinstance(exc, pg_errors.InterfaceError | pg_errors.InternalClientError):
        return False
    try:
        return conn.is_closed()
    except pg_errors.InterfaceError:
        return True


def _encode_json(value: object) -> bytes:
    if isinstance(value, bytes):
        return value
    return orjson.dumps(value)


def _encode_jsonb(value: object) -> bytes:
    return _JSONB_VERSION + _encode_json(value)


def _decode_json(data: bytes) -> object:
    return orjson.loads(data)


def _decode_jsonb(data: bytes) -> object:
    return orjson.loads(memoryview(data)[1:])


async def init_connection(conn: Connection) -> None:
    """Register orjson codecs for `json` and `jsonb` in binary format.

    Parameters accept any orjson-serializable value; `bytes` are taken as already-encoded JSON.
    """
    await conn.set_type_codec(
        "json", schema="pg_catalog", encoder=_encode_json, decoder=_decode_json, format="binary"
    )
    await conn.set_type_codec(
        "jsonb", schema="pg_catalog", encoder=_encode_jsonb, decoder=_decode_jsonb, format="binary"
    )


async def _stateless_reset(conn: Connection) -> None:
    # asyncpg already rolls back unfinished transactions before invoking this hook.
    # Only request pools without session settings, LISTEN or session locks opt in.
    if conn.is_in_transaction():
        await conn.execute("ROLLBACK")


class Database:
    """asyncpg pool whose acquire waits at most `acquire_timeout_s` before shedding.

    Acquire timeouts raise `DatabaseOverloaded` (429, `Retry-After: 1`). Connection failures
    while acquiring or inside the block raise `DatabaseUnavailable` (503, `Retry-After: 2`).
    Both are `ProblemError`s, so request handlers need no extra handling.
    """

    def __init__(self, pool: Pool, *, acquire_timeout_s: float | None) -> None:
        self.pool = pool
        self.acquire_timeout_s = acquire_timeout_s

    @classmethod
    async def open(
        cls,
        settings: DatabaseSettings,
        *,
        application_name: str,
        acquire_timeout_s: float | None = None,
        stateless: bool = False,
    ) -> Self:
        """Create the pool; `acquire_timeout_s` defaults to `QUEUE_BUDGET_MS`.

        Workers that should wait rather than shed pass a longer timeout.
        """
        if acquire_timeout_s is None:
            acquire_timeout_s = settings.queue_budget_ms / 1000
        try:
            pool = await asyncpg.create_pool(
                settings.database_url.get_secret_value(),
                min_size=settings.db_pool_min_size,
                max_size=settings.db_pool_max_size,
                init=init_connection,
                reset=_stateless_reset if stateless else None,
                server_settings={"application_name": application_name},
            )
        except Exception as exc:
            if is_connection_error(exc):
                raise DatabaseUnavailable() from exc
            raise
        return cls(pool, acquire_timeout_s=acquire_timeout_s)

    async def close(self) -> None:
        await self.pool.close()

    @asynccontextmanager
    async def acquire(self, *, wait_s: float | None = None) -> AsyncGenerator[Connection]:
        try:
            timeout = self.acquire_timeout_s if wait_s is None else wait_s
            conn = await self.pool.acquire(timeout=timeout)
        except TimeoutError as exc:
            raise DatabaseOverloaded() from exc
        except Exception as exc:
            if is_connection_error(exc):
                raise DatabaseUnavailable() from exc
            raise
        try:
            yield conn
        except DatabaseUnavailable:
            raise
        except Exception as exc:
            if is_connection_error(exc) or _is_lost(conn, exc):
                raise DatabaseUnavailable() from exc
            raise
        finally:
            # asyncpg inherits acquire's queue timeout unless reset gets its own budget.
            try:
                await self.pool.release(conn, timeout=5.0)
            except TimeoutError:
                # asyncpg discards the connection. The transaction result is already final.
                get_logger().warning("db.reset_timeout")

    @asynccontextmanager
    async def transaction(
        self, *, isolation: IsolationLevel | None = None, readonly: bool = False
    ) -> AsyncGenerator[Connection]:
        """Acquire a connection and run the block in one transaction (commit on success)."""
        async with self.acquire() as conn, conn.transaction(isolation=isolation, readonly=readonly):
            yield conn

    async def ping(self, timeout_s: float = 1.0) -> None:
        """Run `SELECT 1` within `timeout_s`, independent of the queue budget (for /readyz)."""
        async with asyncio.timeout(timeout_s), self.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
