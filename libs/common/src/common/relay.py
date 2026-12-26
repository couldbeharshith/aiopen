import asyncio
import contextlib
import time
from collections.abc import Sequence

import asyncpg
import orjson
import xxhash
from prometheus_client import Gauge, Histogram

from common.db import Connection, init_connection
from common.kafka.producer import AIOProducer, is_fatal
from common.logging import get_logger

BATCH_SIZE = 1000
IDLE_SLEEP_S = 0.02
STANDBY_RETRY_S = 2.0

_FAILURE_BACKOFF_MIN_S = 0.1
_FAILURE_BACKOFF_MAX_S = 2.0
_BACKLOG_COUNT_INTERVAL_S = 1.0

_TRY_LOCK = "SELECT pg_try_advisory_lock($1)"
# The broker needs UTF-8 JSON. Avoid building a Python object graph just to encode it again.
_SELECT = """SELECT id, topic, key, convert_to(payload::text, 'UTF8') AS payload,
                    headers, created_at
             FROM outbox ORDER BY id LIMIT $1"""
_DELETE = "DELETE FROM outbox WHERE id = ANY($1::bigint[])"
_COUNT = "SELECT count(*) FROM outbox"

OUTBOX_BACKLOG = Gauge("outbox_backlog", "Outbox rows not yet acknowledged by Kafka.", ("service",))
OUTBOX_PUBLISH_LATENCY = Histogram(
    "outbox_publish_latency_seconds",
    "Time from outbox insert to Kafka acknowledgement.",
    ("service",),
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
)

_log = get_logger("outbox.relay")

type Row = asyncpg.Record


def advisory_lock_key(service: str) -> int:
    """Stable signed 64-bit advisory lock key for one service's relay."""
    return xxhash.xxh64_intdigest(f"outbox-relay:{service}".encode()) - (1 << 63)


def delivery_headers(headers: dict[str, str], payload: bytes) -> dict[str, str]:
    """Checkout batches persist only headers that cannot be derived from the envelope."""
    if "event_id" in headers:
        return headers
    event = orjson.loads(payload)
    return {
        "event_id": event["id"],
        "event_type": event["type"],
        "schema_version": str(event["schema_version"]),
        "correlation_id": event["correlation_id"],
        **headers,
    }


class OutboxRelay:
    """Publishes the service's `outbox` rows to Kafka in `id` order, at least once.

    Only the instance holding the service's session advisory lock publishes; it reads and
    deletes on the same dedicated connection, so losing the connection also ends leadership.
    Rows are deleted only after Kafka acknowledged them. On a failed delivery the acknowledged
    prefix is deleted and the rest is retried with capped backoff until acknowledged.
    """

    def __init__(
        self,
        service: str,
        *,
        database_url: str,
        bootstrap_servers: str,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        self.service = service
        self.is_leader = False
        self._database_url = database_url
        self._bootstrap_servers = bootstrap_servers
        self._batch_size = batch_size
        self._lock_key = advisory_lock_key(service)
        self._backlog = OUTBOX_BACKLOG.labels(service)
        self._latency = OUTBOX_PUBLISH_LATENCY.labels(service)
        self._producer: AIOProducer | None = None
        self._log = _log.bind(service=service)

    async def run(self) -> None:
        """Run until cancelled, re-electing and reconnecting after any failure."""
        try:
            while True:
                try:
                    await self._session()
                except Exception:
                    self._log.exception("outbox.relay_session_failed")
                await asyncio.sleep(STANDBY_RETRY_S)
        finally:
            self.is_leader = False
            await self._close_producer()

    async def _session(self) -> None:
        conn = await asyncpg.connect(
            self._database_url,
            server_settings={"application_name": f"{self.service}-outbox-relay"},
        )
        try:
            await init_connection(conn)
            standby_logged = False
            while not await conn.fetchval(_TRY_LOCK, self._lock_key):
                if not standby_logged:
                    self._log.info("outbox.relay_standby")
                    standby_logged = True
                await asyncio.sleep(STANDBY_RETRY_S)
            self.is_leader = True
            self._log.info("outbox.relay_leader_acquired")
            await self._publish_forever(conn)
        finally:
            self.is_leader = False
            try:
                await asyncio.shield(conn.close(timeout=2))
            except Exception:
                conn.terminate()

    async def _publish_forever(self, conn: Connection) -> None:
        backoff_s = _FAILURE_BACKOFF_MIN_S
        last_counted_at = 0.0
        while True:
            rows = await conn.fetch(_SELECT, self._batch_size)
            if not rows:
                self._backlog.set(0)
                await asyncio.sleep(IDLE_SLEEP_S)
                continue
            if len(rows) < self._batch_size:
                self._backlog.set(len(rows))
            elif (now := time.monotonic()) - last_counted_at >= _BACKLOG_COUNT_INTERVAL_S:
                self._backlog.set(await conn.fetchval(_COUNT))
                last_counted_at = now

            acked_ids, error = await self._publish(rows)
            if acked_ids:
                await conn.execute(_DELETE, acked_ids)
            if error is None:
                backoff_s = _FAILURE_BACKOFF_MIN_S
                continue

            self._log.warning(
                "outbox.publish_failed",
                error=str(error),
                acked=len(acked_ids),
                pending=len(rows) - len(acked_ids),
                retry_in_s=backoff_s,
            )
            if is_fatal(error):
                await self._close_producer()
            await asyncio.sleep(backoff_s)
            backoff_s = min(backoff_s * 2, _FAILURE_BACKOFF_MAX_S)

    async def _publish(self, rows: Sequence[Row]) -> tuple[list[int], BaseException | None]:
        """Publish rows and await every delivery report.

        Returns the ids of the acknowledged prefix (in `id` order) and the first error, if any.
        Rows after the first failure are retried even if acknowledged, which keeps per-key order
        at the cost of duplicates that consumers dedupe.
        """
        producer = self._ensure_producer()
        deliveries: list[asyncio.Future[float]] = []
        enqueue_error: BaseException | None = None
        for row in rows:
            try:
                delivery = await producer.produce(
                    row["topic"],
                    row["payload"],
                    key=row["key"],
                    headers=delivery_headers(row["headers"], row["payload"]),
                )
            except Exception as exc:
                enqueue_error = exc
                break
            deliveries.append(delivery)

        results = await asyncio.gather(*deliveries, return_exceptions=True)
        acked_ids: list[int] = []
        for row, result in zip(rows, results, strict=False):
            if isinstance(result, BaseException):
                return acked_ids, result
            acked_ids.append(row["id"])
            self._latency.observe(max(0.0, result - row["created_at"].timestamp()))
        return acked_ids, enqueue_error

    def _ensure_producer(self) -> AIOProducer:
        if self._producer is None:
            self._producer = AIOProducer(
                self._bootstrap_servers, client_id=f"{self.service}-outbox-relay"
            )
        return self._producer

    async def _close_producer(self) -> None:
        producer, self._producer = self._producer, None
        if producer is not None:
            with contextlib.suppress(Exception):
                await producer.close()
