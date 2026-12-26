import asyncio
import contextlib
import threading
import time
from collections.abc import Mapping
from typing import Any, Final

from confluent_kafka import KafkaError, KafkaException, Producer

from common.logging import get_logger

PRODUCER_CONFIG: Final[Mapping[str, Any]] = {
    "enable.idempotence": True,
    "acks": "all",
    "linger.ms": 2,
    "compression.type": "lz4",
    "max.in.flight": 5,
}

_POLL_TIMEOUT_S = 0.1
_QUEUE_FULL_WAIT_S = 0.005

_log = get_logger("kafka.producer")

type Headers = dict[str, str | bytes | None]
type Report = tuple[asyncio.Future[float], KafkaError | None, float]


def is_fatal(exc: BaseException) -> bool:
    """True when the producer instance is unusable and must be recreated."""
    if not isinstance(exc, KafkaException) or not exc.args:
        return False
    error = exc.args[0]
    return isinstance(error, KafkaError) and error.fatal()


def _settle(reports: list[Report]) -> None:
    for future, error, acked_at in reports:
        if future.done():
            continue
        if error is None:
            future.set_result(acked_at)
        else:
            future.set_exception(KafkaException(error))


def _log_client_error(error: KafkaError) -> None:
    log = _log.error if error.fatal() else _log.warning
    log("kafka.producer_error", code=error.name(), reason=error.str())


class AIOProducer:
    """Asyncio wrapper over the librdkafka producer with per-message delivery futures.

    The library's own `confluent_kafka.aio.AIOProducer` rejects message headers, which the
    outbox needs, so this wraps the plain `Producer` instead. A daemon thread serves delivery
    reports and settles each future on the event loop with the ack's wall-clock time.
    Must be created inside a running event loop.
    """

    def __init__(self, bootstrap_servers: str, *, client_id: str, **overrides: Any) -> None:
        self._loop = asyncio.get_running_loop()
        self._producer = Producer(
            {
                **PRODUCER_CONFIG,
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "error_cb": _log_client_error,
                **overrides,
            }
        )
        self._reports: list[Report] = []
        self._stopping = threading.Event()
        self._poller = threading.Thread(
            target=self._serve_delivery_reports, name=f"{client_id}-poll", daemon=True
        )
        self._poller.start()

    def _serve_delivery_reports(self) -> None:
        while not self._stopping.is_set():
            self._producer.poll(_POLL_TIMEOUT_S)
            # One event loop wakeup per poll. Only this thread polls until close joins it.
            if self._reports:
                reports, self._reports = self._reports, []
                with contextlib.suppress(RuntimeError):
                    self._loop.call_soon_threadsafe(_settle, reports)

    async def produce(
        self,
        topic: str,
        value: bytes,
        *,
        key: str | bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> asyncio.Future[float]:
        """Enqueue one message; the future resolves to the ack time (epoch seconds) or fails.

        Waits while librdkafka's local queue is full. Raises `KafkaException` when the message
        is rejected before enqueueing (for example after a fatal producer error).
        """
        future: asyncio.Future[float] = self._loop.create_future()

        def on_delivery(error: KafkaError | None, _message: object) -> None:
            self._reports.append((future, error, time.time()))

        kafka_headers: Headers | None = dict(headers) if headers else None
        while True:
            try:
                self._producer.produce(
                    topic, value, key, headers=kafka_headers, on_delivery=on_delivery
                )
            except BufferError:
                await asyncio.sleep(_QUEUE_FULL_WAIT_S)
            else:
                return future

    async def close(self, timeout_s: float = 5.0) -> None:
        """Deliver what is queued (up to `timeout_s`), then stop the delivery-report thread."""
        self._stopping.set()
        await asyncio.to_thread(self._poller.join)
        remaining = await asyncio.to_thread(self._producer.flush, timeout_s)
        _settle(self._reports)
        self._reports.clear()
        if remaining:
            _log.warning("kafka.producer_closed_with_pending", pending=remaining)
        await asyncio.to_thread(self._producer.close)
