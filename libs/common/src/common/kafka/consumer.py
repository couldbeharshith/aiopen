"""Consumer runner: per-partition ordered processing, retries, DLQ and manual offset storage.

The poll loop is the only code that calls the consumer. It hands each partition's messages to
a `_PartitionWorker` task that processes them one at a time; workers record completed offsets
and the poll loop stores them, pauses busy or failing partitions and resumes them later.
Brokerless tests drive `ConsumerRunner` with any object satisfying `KafkaConsumer`.
"""

import asyncio
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from itertools import islice
from typing import Any, Final, Literal, Protocol

import httpx
from asyncpg import exceptions as pg_errors
from confluent_kafka import KafkaError, KafkaException, Message, TopicPartition
from confluent_kafka.aio import AIOConsumer
from prometheus_client import Counter, Gauge, Histogram
from pydantic import ValidationError

from common.context import (
    TraceContext,
    accept_correlation_id,
    bound_request_context,
    new_correlation_id,
    parse_traceparent,
)
from common.db import DatabaseOverloaded, is_connection_error
from common.events import Envelope, decode_envelope, dlq_topic, spec_for_type
from common.logging import get_logger

DEFAULT_BATCH_SIZE: Final = 500
DEFAULT_POLL_TIMEOUT_S: Final = 0.03
HANDLER_RETRIES: Final = 5
HANDLER_RETRY_BASE_S: Final = 0.05
HANDLER_RETRY_CAP_S: Final = 1.6
TRANSIENT_RETRY_BASE_S: Final = 0.1
TRANSIENT_RETRY_CAP_S: Final = 5.0
LAG_INTERVAL_S: Final = 5.0
SHUTDOWN_TIMEOUT_S: Final = 10.0

CONSUMER_CONFIG: Final[Mapping[str, Any]] = {
    "enable.auto.commit": True,
    "enable.auto.offset.store": False,
    "auto.offset.reset": "earliest",
}

DLQ_ERROR_HEADER: Final = "x-error"
DLQ_CONSUMER_HEADER: Final = "x-consumer"
DLQ_ATTEMPTS_HEADER: Final = "x-attempts"
DLQ_TOPIC_HEADER: Final = "x-original-topic"
DLQ_PARTITION_HEADER: Final = "x-original-partition"
DLQ_OFFSET_HEADER: Final = "x-original-offset"
REPLAYED_HEADER: Final = "x-replayed"

_DLQ_HEADER_NAMES = frozenset(
    {
        DLQ_ERROR_HEADER,
        DLQ_CONSUMER_HEADER,
        DLQ_ATTEMPTS_HEADER,
        DLQ_TOPIC_HEADER,
        DLQ_PARTITION_HEADER,
        DLQ_OFFSET_HEADER,
        REPLAYED_HEADER,
    }
)
_MAX_ERROR_LENGTH = 1000

CONSUMER_EVENTS = Counter(
    "consumer_events_total",
    "Consumed messages by final outcome (processed, skipped, dead_lettered) and retries.",
    ("group", "topic", "outcome"),
)
CONSUMER_HANDLE_SECONDS = Histogram(
    "consumer_handle_seconds",
    "Duration of one handler invocation.",
    ("group", "topic"),
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Messages between the next unprocessed offset and the high watermark, summed over the "
    "partitions this process owns.",
    ("group", "topic"),
)

_log = get_logger("kafka.consumer")

type ErrorKind = Literal["transient", "invalid", "handler"]
type RebalanceCallback = Callable[[Any, list[TopicPartition]], Awaitable[None]]


class TransientError(Exception):
    """Raise from a handler for an infrastructure failure; the message is retried until it works."""


class InvalidEventError(Exception):
    """Raise from a handler for an event that can never succeed; it goes to the DLQ at once."""


_TRANSIENT_TYPES: tuple[type[BaseException], ...] = (
    TransientError,
    DatabaseOverloaded,
    TimeoutError,
    httpx.TransportError,
    pg_errors.SerializationError,
    pg_errors.DeadlockDetectedError,
)


def classify_error(exc: BaseException) -> ErrorKind:
    """Transient errors retry forever, invalid events go to the DLQ, others retry then DLQ."""
    if isinstance(exc, _TRANSIENT_TYPES) or is_connection_error(exc):
        return "transient"
    if isinstance(exc, InvalidEventError | ValidationError):
        return "invalid"
    return "handler"


@dataclass(frozen=True, slots=True)
class ConsumedEvent:
    envelope: Envelope[Any]
    topic: str
    partition: int
    offset: int
    key: bytes | None
    headers: Mapping[str, str]


type EventHandler = Callable[[ConsumedEvent], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class Subscription:
    """A handler and the `event_type` header values it wants.

    `required_headers` narrows the pre-filter further (for example `{"has_order": "1"}`).
    Messages that do not match are skipped and their offsets stored without JSON parsing.
    `mixed_batch` lets this handler batch different types in partition order.
    """

    event_types: frozenset[str]
    handler: EventHandler
    required_headers: Mapping[str, str] = field(default_factory=dict[str, str])
    batch: Callable[[list[ConsumedEvent]], Awaitable[None]] | None = None
    mixed_batch: bool = False

    def __post_init__(self) -> None:
        if not self.event_types:
            raise ValueError("a subscription needs at least one event type")
        for event_type in self.event_types:
            spec_for_type(event_type)

    @property
    def topics(self) -> frozenset[str]:
        return frozenset(spec_for_type(event_type).topic for event_type in self.event_types)

    def matches(self, headers: Mapping[str, str]) -> bool:
        return all(headers.get(name) == value for name, value in self.required_headers.items())


class KafkaConsumer(Protocol):
    """The consumer calls the runner makes; `confluent_kafka.aio.AIOConsumer` satisfies it."""

    async def subscribe(
        self, topics: list[str], *, on_revoke: RebalanceCallback, on_lost: RebalanceCallback
    ) -> object: ...

    async def consume(self, num_messages: int, timeout: float) -> list[Message]: ...  # noqa: ASYNC109

    async def store_offsets(self, *, offsets: list[TopicPartition]) -> object: ...

    async def pause(self, partitions: list[TopicPartition]) -> object: ...

    async def resume(self, partitions: list[TopicPartition]) -> object: ...

    async def get_watermark_offsets(
        self,
        partition: TopicPartition,
        timeout: float,  # noqa: ASYNC109
        cached: bool,
    ) -> tuple[int, int]: ...


class DeadLetterProducer(Protocol):
    """Publishes to the DLQ; `common.kafka.producer.AIOProducer` satisfies it."""

    async def produce(
        self,
        topic: str,
        value: bytes,
        *,
        key: str | bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Awaitable[object]: ...


def consumer_config(
    bootstrap_servers: str, *, group_id: str, client_id: str, **overrides: Any
) -> dict[str, Any]:
    return {
        **CONSUMER_CONFIG,
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "client.id": client_id,
        **overrides,
    }


async def _log_client_error(error: KafkaError) -> None:
    log = _log.error if error.fatal() else _log.warning
    log("kafka.consumer_error", code=error.name(), reason=error.str())


def create_consumer(
    bootstrap_servers: str, *, group_id: str, client_id: str, **overrides: Any
) -> AIOConsumer:
    """`AIOConsumer` with manual offset store; must be created inside a running event loop."""
    config = consumer_config(
        bootstrap_servers,
        group_id=group_id,
        client_id=client_id,
        error_cb=_log_client_error,
        **overrides,
    )
    return AIOConsumer(config, max_workers=4)


def message_headers(message: Message) -> dict[str, str]:
    raw = message.headers()
    if not raw:
        return {}
    items = raw.items() if isinstance(raw, dict) else raw
    headers: dict[str, str] = {}
    for name, value in items:
        if value is None:
            continue
        headers[name] = value.decode(errors="replace") if isinstance(value, bytes) else value
    return headers


def dead_letter_headers(
    headers: Mapping[str, str],
    *,
    error: BaseException,
    consumer: str,
    attempts: int,
    topic: str,
    partition: int,
    offset: int,
) -> dict[str, str]:
    """Original headers (minus earlier DLQ and replay markers) plus the error headers."""
    kept = {name: value for name, value in headers.items() if name not in _DLQ_HEADER_NAMES}
    return {
        **kept,
        DLQ_ERROR_HEADER: f"{type(error).__name__}: {error}"[:_MAX_ERROR_LENGTH],
        DLQ_CONSUMER_HEADER: consumer,
        DLQ_ATTEMPTS_HEADER: str(attempts),
        DLQ_TOPIC_HEADER: topic,
        DLQ_PARTITION_HEADER: str(partition),
        DLQ_OFFSET_HEADER: str(offset),
    }


def _request_context(headers: Mapping[str, str]) -> tuple[str, TraceContext]:
    correlation_id = accept_correlation_id(headers.get("correlation_id")) or new_correlation_id()
    parent = parse_traceparent(headers.get("traceparent"))
    return correlation_id, parent.child() if parent else TraceContext.new()


def _backoff(attempt: int, base_s: float, cap_s: float) -> float:
    return min(cap_s, base_s * 2**attempt)


def _offset(message: Message) -> int:
    offset = message.offset()
    if offset is None:
        raise ValueError("consumed message has no offset")
    return offset


class _Abandoned(Exception):
    """The worker was closed while waiting to retry; the message stays unstored."""


class _PartitionWorker:
    """Processes one partition's messages sequentially in offset order."""

    def __init__(self, runner: "ConsumerRunner", topic: str, partition: int) -> None:
        self.runner = runner
        self.topic = topic
        self.partition = partition
        self.queue: deque[Message] = deque()
        self.fetched_up_to = -1
        self.position: int | None = None
        self.unstored_offset: int | None = None
        self.retrying = False
        self.paused = False
        self._wakeup = asyncio.Event()
        self._closed = asyncio.Event()
        self.task = asyncio.create_task(self._run(), name=f"consumer:{topic}[{partition}]")

    @property
    def topic_partition(self) -> TopicPartition:
        return TopicPartition(self.topic, self.partition)

    def submit(self, messages: Iterable[Message]) -> None:
        for message in messages:
            offset = _offset(message)
            if offset < self.fetched_up_to:
                continue
            if self.position is None:
                self.position = offset
            self.queue.append(message)
            self.fetched_up_to = offset + 1
        self._wakeup.set()

    def close(self) -> None:
        self._closed.set()
        self._wakeup.set()

    def take_unstored_offset(self) -> TopicPartition | None:
        offset, self.unstored_offset = self.unstored_offset, None
        if offset is None:
            return None
        return TopicPartition(self.topic, self.partition, offset)

    async def sleep(self, delay_s: float) -> None:
        """Wait before a retry; raises `_Abandoned` as soon as the worker is closed."""
        try:
            await asyncio.wait_for(self._closed.wait(), delay_s)
        except TimeoutError:
            return
        raise _Abandoned

    async def _run(self) -> None:
        while not self._closed.is_set():
            if not self.queue:
                self._wakeup.clear()
                await self._wakeup.wait()
                continue
            message = self.queue[0]
            try:
                count = await self.runner.process_group(self)
                if not count:
                    await self.runner.process(self, message)
                    count = 1
            except _Abandoned:
                return
            finally:
                self.retrying = False
            for _ in range(count):
                message = self.queue.popleft()
            self.position = self.unstored_offset = _offset(message) + 1


class ConsumerRunner:
    """Runs subscriptions over one consumer group with ordered, at-least-once processing.

    Offsets are stored (and auto-committed by librdkafka) only after a message's handler
    returned, was skipped by the pre-filter, or was published to `<topic>.dlq`. Transient
    errors retry forever with capped exponential backoff while the partition is paused;
    handler errors retry `handler_retries` times; validation errors go to the DLQ at once.
    Handlers must make their effects idempotent (Inbox or version guard): a crash or
    rebalance redelivers messages whose offsets were not yet committed.
    """

    def __init__(
        self,
        consumer: KafkaConsumer,
        *,
        name: str,
        subscriptions: Iterable[Subscription],
        dead_letters: DeadLetterProducer,
        batch_size: int = DEFAULT_BATCH_SIZE,
        poll_timeout_s: float = DEFAULT_POLL_TIMEOUT_S,
        max_buffered_per_partition: int | None = None,
        handler_retries: int = HANDLER_RETRIES,
        handler_retry_base_s: float = HANDLER_RETRY_BASE_S,
        handler_retry_cap_s: float = HANDLER_RETRY_CAP_S,
        transient_retry_base_s: float = TRANSIENT_RETRY_BASE_S,
        transient_retry_cap_s: float = TRANSIENT_RETRY_CAP_S,
        lag_interval_s: float = LAG_INTERVAL_S,
        shutdown_timeout_s: float = SHUTDOWN_TIMEOUT_S,
    ) -> None:
        self.name = name
        self._consumer = consumer
        self._dead_letters = dead_letters
        self._routes: dict[str, Subscription] = {}
        for subscription in subscriptions:
            for event_type in subscription.event_types:
                if event_type in self._routes:
                    raise ValueError(f"{event_type!r} has more than one subscription")
                self._routes[event_type] = subscription
        if not self._routes:
            raise ValueError("a consumer runner needs at least one subscription")
        self.topics = sorted({spec_for_type(event_type).topic for event_type in self._routes})
        self._batch_size = batch_size
        self._poll_timeout_s = poll_timeout_s
        # A full fetch from a single hot partition should not immediately pause it.
        self._pause_at = max_buffered_per_partition or 4 * batch_size
        self._resume_below = max(1, self._pause_at // 2)
        self._handler_retries = handler_retries
        self._handler_retry_base_s = handler_retry_base_s
        self._handler_retry_cap_s = handler_retry_cap_s
        self._transient_retry_base_s = transient_retry_base_s
        self._transient_retry_cap_s = transient_retry_cap_s
        self._lag_interval_s = lag_interval_s
        self._shutdown_timeout_s = shutdown_timeout_s
        self._workers: dict[tuple[str, int], _PartitionWorker] = {}
        self._stopping = asyncio.Event()
        self._failure: BaseException | None = None

    def stop(self) -> None:
        """Ask `run` to return after in-flight messages finish; queued ones are left unstored."""
        self._stopping.set()

    async def run(self) -> None:
        """Subscribe and process until `stop`; the caller closes the consumer afterwards."""
        await self._consumer.subscribe(
            self.topics, on_revoke=self._on_revoke, on_lost=self._on_lost
        )
        _log.info("consumer.started", consumer=self.name, topics=self.topics)
        next_lag_report = time.monotonic()
        try:
            while not self._stopping.is_set():
                messages = await self._consumer.consume(
                    num_messages=self._batch_size, timeout=self._poll_timeout_s
                )
                if messages:
                    self._dispatch(messages)
                else:
                    await asyncio.sleep(0)
                await self._store_offsets(list(self._workers.values()))
                await self._apply_flow_control()
                if time.monotonic() >= next_lag_report:
                    await self._report_lag()
                    next_lag_report = time.monotonic() + self._lag_interval_s
        finally:
            workers = list(self._workers.values())
            await self._close_workers(workers, self._shutdown_timeout_s)
            await self._store_offsets(workers)
            self._workers.clear()
            _log.info("consumer.stopped", consumer=self.name)
        if self._failure is not None:
            raise self._failure

    def _dispatch(self, messages: list[Message]) -> None:
        by_partition: dict[tuple[str, int], list[Message]] = {}
        for message in messages:
            error = message.error()
            if error is not None:
                if error.fatal():
                    raise KafkaException(error)
                _log.warning("kafka.consumer_error", code=error.name(), reason=error.str())
                continue
            topic, partition = message.topic(), message.partition()
            if topic is None or partition is None:
                continue
            by_partition.setdefault((topic, partition), []).append(message)
        for key, chunk in by_partition.items():
            worker = self._workers.get(key)
            if worker is None:
                worker = self._workers[key] = _PartitionWorker(self, *key)
                worker.task.add_done_callback(self._on_worker_done)
            worker.submit(chunk)

    def _on_worker_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled() or task.exception() is None:
            return
        self._failure = task.exception()
        _log.error("consumer.worker_crashed", consumer=self.name, exc_info=self._failure)
        self._stopping.set()

    async def _store_offsets(self, workers: Iterable[_PartitionWorker]) -> None:
        offsets = [tp for worker in workers if (tp := worker.take_unstored_offset()) is not None]
        if not offsets:
            return
        try:
            await self._consumer.store_offsets(offsets=offsets)
        except KafkaException as exc:
            _log.warning("consumer.store_offsets_failed", consumer=self.name, error=str(exc))

    async def _apply_flow_control(self) -> None:
        to_pause: list[TopicPartition] = []
        to_resume: list[TopicPartition] = []
        for worker in list(self._workers.values()):
            limit = self._resume_below if worker.paused else self._pause_at
            should_pause = worker.retrying or len(worker.queue) >= limit
            if should_pause != worker.paused:
                worker.paused = should_pause
                (to_pause if should_pause else to_resume).append(worker.topic_partition)
        try:
            if to_pause:
                await self._consumer.pause(to_pause)
            if to_resume:
                await self._consumer.resume(to_resume)
        except KafkaException as exc:
            _log.warning("consumer.flow_control_failed", consumer=self.name, error=str(exc))

    async def _report_lag(self) -> None:
        lag = dict.fromkeys(self.topics, 0)
        for worker in list(self._workers.values()):
            if worker.position is None:
                continue
            try:
                _low, high = await self._consumer.get_watermark_offsets(
                    worker.topic_partition, timeout=1.0, cached=True
                )
            except KafkaException:
                continue
            if high >= 0 and worker.topic in lag:
                lag[worker.topic] += max(0, high - worker.position)
        for topic, value in lag.items():
            CONSUMER_LAG.labels(self.name, topic).set(value)

    async def _close_workers(self, workers: list[_PartitionWorker], timeout_s: float) -> None:
        for worker in workers:
            worker.close()
        tasks = [worker.task for worker in workers if not worker.task.done()]
        if not tasks:
            return
        _done, pending = await asyncio.wait(tasks, timeout=timeout_s)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    def _release(self, partitions: list[TopicPartition]) -> list[_PartitionWorker]:
        keys = [(tp.topic, tp.partition) for tp in partitions]
        return [worker for key in keys if (worker := self._workers.pop(key, None)) is not None]

    async def _on_revoke(self, _consumer: object, partitions: list[TopicPartition]) -> None:
        workers = self._release(partitions)
        await self._close_workers(workers, self._shutdown_timeout_s)
        await self._store_offsets(workers)
        _log.info("consumer.partitions_revoked", consumer=self.name, count=len(partitions))

    async def _on_lost(self, _consumer: object, partitions: list[TopicPartition]) -> None:
        await self._close_workers(self._release(partitions), 0)
        _log.warning("consumer.partitions_lost", consumer=self.name, count=len(partitions))

    async def process_group(self, worker: _PartitionWorker) -> int:
        """Commit only a contiguous prefix. On failure use the single-event retry and DLQ path."""
        if len(worker.queue) < 2:
            return 0
        kind = message_headers(worker.queue[0]).get("event_type", "")
        route = self._routes.get(kind)
        if not route or not route.batch:
            return 0
        group: list[ConsumedEvent] = []
        skipped = 0
        started = time.perf_counter()
        try:
            for item in islice(worker.queue, 96):
                headers = message_headers(item)
                # Unsubscribed records need no side effect. Count them only after commit.
                item_kind = headers.get("event_type", "")
                item_route = self._routes.get(item_kind)
                if item_route is None:
                    skipped += 1
                    continue
                if item_route is not route or (item_kind != kind and not route.mixed_batch):
                    break
                if not route.matches(headers):
                    break
                model = spec_for_type(item_kind).envelope_model
                body = model.model_validate_json(item.value() or b"")
                if body.type != item_kind:
                    break
                group.append(
                    ConsumedEvent(
                        body, worker.topic, worker.partition, _offset(item), item.key(), headers
                    )
                )
            if len(group) < 2:
                return 0
            with bound_request_context(*_request_context(group[0].headers)):
                await route.batch(group)
        except Exception:
            CONSUMER_EVENTS.labels(self.name, worker.topic, "batch_fallback").inc()
            return 0
        self._observe(worker.topic, started)
        CONSUMER_EVENTS.labels(self.name, worker.topic, "processed").inc(len(group))
        if skipped:
            CONSUMER_EVENTS.labels(self.name, worker.topic, "skipped").inc(skipped)
        return len(group) + skipped

    async def process(self, worker: _PartitionWorker, message: Message) -> None:
        """Pre-filter, decode and handle one message; returns once its offset may be stored."""
        headers = message_headers(message)
        subscription = self._routes.get(headers.get("event_type", ""))
        if subscription is None or not subscription.matches(headers):
            CONSUMER_EVENTS.labels(self.name, worker.topic, "skipped").inc()
            return
        with bound_request_context(*_request_context(headers)):
            try:
                envelope = decode_envelope(message.value() or b"")
                if envelope.type != headers["event_type"]:
                    raise InvalidEventError(
                        f"envelope type {envelope.type!r} does not match the event_type header"
                    )
            except Exception as exc:
                await self._dead_letter(worker, message, headers, exc, attempts=1)
                return
            event = ConsumedEvent(
                envelope=envelope,
                topic=worker.topic,
                partition=worker.partition,
                offset=_offset(message),
                key=message.key(),
                headers=headers,
            )
            await self._handle(worker, message, subscription, event)

    async def _handle(
        self,
        worker: _PartitionWorker,
        message: Message,
        subscription: Subscription,
        event: ConsumedEvent,
    ) -> None:
        failures = 0
        transient_failures = 0
        while True:
            started_at = time.perf_counter()
            try:
                await subscription.handler(event)
            except Exception as exc:
                self._observe(worker.topic, started_at)
                kind = classify_error(exc)
                if kind == "invalid":
                    await self._dead_letter(worker, message, event.headers, exc, failures + 1)
                    return
                if kind == "transient":
                    worker.retrying = True
                    delay_s = self._transient_delay(transient_failures)
                    transient_failures += 1
                    self._log_retry("consumer.transient_error", event, exc, delay_s)
                else:
                    failures += 1
                    if failures > self._handler_retries:
                        await self._dead_letter(worker, message, event.headers, exc, failures)
                        return
                    delay_s = _backoff(
                        failures - 1, self._handler_retry_base_s, self._handler_retry_cap_s
                    )
                    self._log_retry("consumer.handler_error", event, exc, delay_s, failures)
                CONSUMER_EVENTS.labels(self.name, worker.topic, "retried").inc()
                await worker.sleep(delay_s)
            else:
                self._observe(worker.topic, started_at)
                CONSUMER_EVENTS.labels(self.name, worker.topic, "processed").inc()
                return

    async def _dead_letter(
        self,
        worker: _PartitionWorker,
        message: Message,
        headers: Mapping[str, str],
        error: BaseException,
        attempts: int,
    ) -> None:
        offset = _offset(message)
        topic = dlq_topic(worker.topic)
        dlq_headers = dead_letter_headers(
            headers,
            error=error,
            consumer=self.name,
            attempts=attempts,
            topic=worker.topic,
            partition=worker.partition,
            offset=offset,
        )
        publish_failures = 0
        while True:
            try:
                delivery = await self._dead_letters.produce(
                    topic, message.value() or b"", key=message.key(), headers=dlq_headers
                )
                await delivery
                break
            except Exception as exc:
                worker.retrying = True
                delay_s = self._transient_delay(publish_failures)
                publish_failures += 1
                _log.warning(
                    "consumer.dlq_publish_failed",
                    consumer=self.name,
                    topic=topic,
                    error=str(exc),
                    retry_in_s=round(delay_s, 3),
                )
                await worker.sleep(delay_s)
        CONSUMER_EVENTS.labels(self.name, worker.topic, "dead_lettered").inc()
        _log.error(
            "consumer.dead_lettered",
            consumer=self.name,
            topic=worker.topic,
            partition=worker.partition,
            offset=offset,
            event_type=headers.get("event_type"),
            event_id=headers.get("event_id"),
            attempts=attempts,
            error=dlq_headers[DLQ_ERROR_HEADER],
        )

    def _transient_delay(self, attempt: int) -> float:
        delay_s = _backoff(attempt, self._transient_retry_base_s, self._transient_retry_cap_s)
        return delay_s * random.uniform(0.5, 1.0)

    def _observe(self, topic: str, started_at: float) -> None:
        CONSUMER_HANDLE_SECONDS.labels(self.name, topic).observe(time.perf_counter() - started_at)

    def _log_retry(
        self,
        log_event: str,
        event: ConsumedEvent,
        error: BaseException,
        delay_s: float,
        attempt: int | None = None,
    ) -> None:
        _log.warning(
            log_event,
            consumer=self.name,
            topic=event.topic,
            partition=event.partition,
            offset=event.offset,
            event_type=event.envelope.type,
            event_id=str(event.envelope.id),
            attempt=attempt,
            error=f"{type(error).__name__}: {error}"[:_MAX_ERROR_LENGTH],
            retry_in_s=round(delay_s, 3),
        )
