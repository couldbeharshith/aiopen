import asyncio
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Mapping
from dataclasses import dataclass, field
from typing import Literal

import pytest
from confluent_kafka import Message, TopicPartition
from hypothesis import given, settings
from hypothesis import strategies as st

from common.events import (
    CHECKOUT_ORDERS_TOPIC,
    INVENTORY_COMMANDS_TOPIC,
    ConfirmReservation,
    EventData,
    OrderConfirmed,
    OrderCreated,
    OrderFailed,
    ReleaseReservation,
    make_envelope,
)
from common.kafka.consumer import (
    DLQ_OFFSET_HEADER,
    DLQ_PARTITION_HEADER,
    DLQ_TOPIC_HEADER,
    ConsumedEvent,
    ConsumerRunner,
    InvalidEventError,
    RebalanceCallback,
    Subscription,
    TransientError,
)

type PartitionKey = tuple[str, int]
type Failure = Literal["transient", "handler"]
type FinalOutcome = Literal["processed", "skipped", "handler_dlq", "invalid_dlq"]

HANDLER_RETRIES = 2
POLL_TIMEOUT_S = 0.001
RETRY_BASE_S = 0.0005
RETRY_CAP_S = 0.002
SCENARIO_TIMEOUT_S = 15.0

PARTITIONS: list[PartitionKey] = [
    *((INVENTORY_COMMANDS_TOPIC, partition) for partition in range(3)),
    *((CHECKOUT_ORDERS_TOPIC, partition) for partition in range(2)),
]
SUBSCRIBED_TYPES = frozenset({ConfirmReservation.event_type, OrderCreated.event_type})


@dataclass(frozen=True, slots=True)
class PlannedMessage:
    topic: str
    partition: int
    offset: int
    outcome: FinalOutcome
    failures: tuple[Failure, ...]
    yields: int
    failed_order: bool = False
    header_type: str | None = None

    @property
    def key(self) -> PartitionKey:
        return self.topic, self.partition

    @property
    def expected_attempts(self) -> int:
        match self.outcome:
            case "processed":
                return len(self.failures) + 1
            case "handler_dlq":
                return HANDLER_RETRIES + 1
            case "invalid_dlq":
                return 1
            case "skipped":
                return 0

    def payload(self) -> EventData:
        store_id, product_id = f"s{self.partition}", f"p{self.offset}"
        reservation_id, order_id = uuid.UUID(int=self.offset), uuid.UUID(int=1)
        if self.topic == INVENTORY_COMMANDS_TOPIC and self.outcome == "skipped":
            return ReleaseReservation(
                store_id=store_id,
                product_id=product_id,
                reservation_id=reservation_id,
                order_id=order_id,
                reason="cancelled",
            )
        if self.topic == INVENTORY_COMMANDS_TOPIC:
            return ConfirmReservation(
                store_id=store_id,
                product_id=product_id,
                reservation_id=reservation_id,
                order_id=order_id,
            )
        order_type = OrderConfirmed if self.outcome == "skipped" else OrderCreated
        if self.failed_order:
            order_type = OrderFailed
        return order_type(
            order_id=order_id,
            user_id=uuid.UUID(int=2),
            reservation_id=reservation_id,
            store_id=store_id,
            product_id=product_id,
            qty=1,
            amount_paise=100,
            status="FAILED" if self.failed_order else "CONFIRMED",
        )

    def to_message(self) -> Message:
        envelope = make_envelope(self.payload(), source="property-13", aggregate_version=0)
        metadata = envelope.kafka_headers()
        if self.header_type:
            metadata["event_type"] = self.header_type
        headers: list[tuple[str, str | bytes | None]] = [
            (name, value.encode()) for name, value in metadata.items()
        ]
        return Message(
            topic=self.topic,
            partition=self.partition,
            offset=self.offset,
            key=envelope.partition_key.encode(),
            value=envelope.to_bytes(),
            headers=headers,
        )


@dataclass(frozen=True, slots=True)
class Scenario:
    arrival: list[PlannedMessage]
    batch_size: int
    max_buffered: int

    def by_partition(self) -> dict[PartitionKey, list[PlannedMessage]]:
        grouped: dict[PartitionKey, list[PlannedMessage]] = defaultdict(list)
        for message in self.arrival:
            grouped[message.key].append(message)
        return {key: sorted(items, key=lambda m: m.offset) for key, items in grouped.items()}


failure_kinds: st.SearchStrategy[Failure] = st.sampled_from(["transient", "handler"])
failure_lists = st.lists(failure_kinds, max_size=3).filter(
    lambda failures: failures.count("handler") <= HANDLER_RETRIES
)
outcomes: st.SearchStrategy[FinalOutcome] = st.sampled_from(
    ["processed", "processed", "processed", "processed", "skipped", "handler_dlq", "invalid_dlq"]
)


@st.composite
def scenarios(draw: st.DrawFn) -> Scenario:
    keys = draw(st.lists(st.sampled_from(PARTITIONS), min_size=1, max_size=4, unique=True))
    planned: dict[PartitionKey, list[PlannedMessage]] = {}
    for key in keys:
        offset = draw(st.integers(0, 1000))
        messages: list[PlannedMessage] = []
        for _ in range(draw(st.integers(1, 8))):
            outcome = draw(outcomes)
            failures = tuple(draw(failure_lists)) if outcome == "processed" else ()
            messages.append(
                PlannedMessage(*key, offset, outcome, failures, draw(st.integers(0, 2)))
            )
            offset += draw(st.integers(1, 3))
        planned[key] = messages
    order = draw(st.permutations([key for key in keys for _ in planned[key]]))
    cursors = dict.fromkeys(keys, 0)
    arrival: list[PlannedMessage] = []
    for key in order:
        arrival.append(planned[key][cursors[key]])
        cursors[key] += 1
    return Scenario(arrival, draw(st.integers(1, 6)), draw(st.integers(1, 4)))


@dataclass
class Recorder:
    """What the runner did, recorded by the fakes; violations are asserted after the run.

    Handlers must not assert themselves: the runner would treat an AssertionError as a
    handler failure and retry or dead-letter it.
    """

    scenario: Scenario
    planned: dict[tuple[PartitionKey, int], PlannedMessage] = field(init=False)
    partitions: dict[PartitionKey, list[PlannedMessage]] = field(init=False)
    batches: list[list[int]] = field(default_factory=list)
    calls: defaultdict[PartitionKey, list[int]] = field(default_factory=lambda: defaultdict(list))
    finished: defaultdict[PartitionKey, list[int]] = field(
        default_factory=lambda: defaultdict(list)
    )
    stored: defaultdict[PartitionKey, list[int]] = field(default_factory=lambda: defaultdict(list))
    attempts: defaultdict[tuple[PartitionKey, int], int] = field(
        default_factory=lambda: defaultdict(int)
    )
    in_flight: set[PartitionKey] = field(default_factory=set[PartitionKey])
    violations: list[str] = field(default_factory=list[str])
    all_stored: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self) -> None:
        self.planned = {(m.key, m.offset): m for m in self.scenario.arrival}
        self.partitions = self.scenario.by_partition()

    def finish(self, key: PartitionKey, offset: int) -> None:
        self.finished[key].append(offset)

    def check_store(self, key: PartitionKey, offset: int) -> None:
        previous = self.stored[key][-1] if self.stored[key] else None
        if previous is not None and offset <= previous:
            self.violations.append(f"{key}: stored {offset} after {previous}")
        if (key, offset - 1) not in self.planned:
            self.violations.append(f"{key}: stored {offset}, which follows no consumed message")
        done = set(self.finished[key])
        for message in self.partitions[key]:
            if message.offset >= offset:
                break
            if message.outcome != "skipped" and message.offset not in done:
                self.violations.append(f"{key}: stored {offset} before {message.offset} finished")
        self.stored[key].append(offset)
        if all(
            self.stored[key] and self.stored[key][-1] == messages[-1].offset + 1
            for key, messages in self.partitions.items()
        ):
            self.all_stored.set()

    async def handle(self, event: ConsumedEvent) -> None:
        key = (event.topic, event.partition)
        message = self.planned[(key, event.offset)]
        if key in self.in_flight:
            self.violations.append(f"{key}: handler for {event.offset} overlapped another")
        self.in_flight.add(key)
        self.calls[key].append(event.offset)
        attempt = self.attempts[(key, event.offset)]
        self.attempts[(key, event.offset)] += 1
        try:
            for _ in range(message.yields):
                await asyncio.sleep(0)
            match message.outcome:
                case "invalid_dlq":
                    raise InvalidEventError("never valid")
                case "handler_dlq":
                    raise RuntimeError("always fails")
                case _ if attempt < len(message.failures):
                    if message.failures[attempt] == "transient":
                        raise TransientError("broker away")
                    raise RuntimeError("flaky")
                case _:
                    self.finish(key, event.offset)
        finally:
            self.in_flight.discard(key)


class FakeConsumer:
    """Delivers the scenario in arrival order, honouring pause like librdkafka.

    A paused partition's undelivered messages stay queued and are fetched after resume.
    """

    def __init__(self, recorder: Recorder) -> None:
        self.recorder = recorder
        self.pending = [message.to_message() for message in recorder.scenario.arrival]
        self.paused: set[PartitionKey] = set()
        self.subscribed: list[str] = []

    async def subscribe(
        self, topics: list[str], *, on_revoke: RebalanceCallback, on_lost: RebalanceCallback
    ) -> None:
        self.subscribed = topics

    async def consume(self, num_messages: int, timeout: float) -> list[Message]:  # noqa: ASYNC109
        batch: list[Message] = []
        remaining: list[Message] = []
        for message in self.pending:
            key = (message.topic() or "", message.partition() or 0)
            if len(batch) < num_messages and key not in self.paused:
                batch.append(message)
            else:
                remaining.append(message)
        self.pending = remaining
        await asyncio.sleep(0 if batch else timeout)
        return batch

    async def store_offsets(self, *, offsets: list[TopicPartition]) -> None:
        for tp in offsets:
            self.recorder.check_store((tp.topic, tp.partition), tp.offset)

    async def pause(self, partitions: list[TopicPartition]) -> None:
        self.paused.update((tp.topic, tp.partition) for tp in partitions)

    async def resume(self, partitions: list[TopicPartition]) -> None:
        self.paused.difference_update((tp.topic, tp.partition) for tp in partitions)

    async def get_watermark_offsets(
        self,
        partition: TopicPartition,
        timeout: float,  # noqa: ASYNC109
        cached: bool,
    ) -> tuple[int, int]:
        messages = self.recorder.partitions.get((partition.topic, partition.partition), [])
        return (messages[0].offset, messages[-1].offset + 1) if messages else (-1, -1)


class FakeDeadLetters:
    def __init__(self, recorder: Recorder) -> None:
        self.recorder = recorder

    async def produce(
        self,
        topic: str,
        value: bytes,
        *,
        key: str | bytes | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Awaitable[object]:
        assert headers is not None
        original = (headers[DLQ_TOPIC_HEADER], int(headers[DLQ_PARTITION_HEADER]))
        if topic != f"{original[0]}.dlq":
            self.recorder.violations.append(f"dead-lettered to {topic} from {original}")
        self.recorder.finish(original, int(headers[DLQ_OFFSET_HEADER]))
        delivered: asyncio.Future[object] = asyncio.get_running_loop().create_future()
        delivered.set_result(None)
        return delivered


async def run_scenario(
    scenario: Scenario, *, batch_failure: bool | None = None, mixed_batch: bool = False
) -> Recorder:
    recorder = Recorder(scenario)

    async def batch(group: list[ConsumedEvent]) -> None:
        recorder.batches.append([event.offset for event in group])
        if batch_failure:
            raise RuntimeError("transaction aborted")
        for event in group:
            recorder.finish((event.topic, event.partition), event.offset)

    grouped = batch if batch_failure is not None else None
    types = SUBSCRIBED_TYPES | {OrderFailed.event_type}
    runner = ConsumerRunner(
        FakeConsumer(recorder),
        name="property-13",
        subscriptions=[
            Subscription(types, recorder.handle, batch=grouped, mixed_batch=mixed_batch)
        ],
        dead_letters=FakeDeadLetters(recorder),
        batch_size=scenario.batch_size,
        poll_timeout_s=POLL_TIMEOUT_S,
        max_buffered_per_partition=scenario.max_buffered,
        handler_retries=HANDLER_RETRIES,
        handler_retry_base_s=RETRY_BASE_S,
        handler_retry_cap_s=RETRY_CAP_S,
        transient_retry_base_s=RETRY_BASE_S,
        transient_retry_cap_s=RETRY_CAP_S,
        shutdown_timeout_s=1.0,
    )
    task = asyncio.create_task(runner.run())
    stored = asyncio.create_task(recorder.all_stored.wait())
    try:
        await asyncio.wait(
            {task, stored}, timeout=SCENARIO_TIMEOUT_S, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        stored.cancel()
        runner.stop()
        await task
    assert recorder.all_stored.is_set(), "the runner did not store every partition's offsets"
    return recorder


@pytest.mark.unit
@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("fail", [False, True])
async def test_interleaved_types_keep_partition_order(mixed: bool, fail: bool) -> None:
    topic = CHECKOUT_ORDERS_TOPIC
    messages = [
        PlannedMessage(topic, 0, 0, "processed", (), 0),
        PlannedMessage(topic, 0, 1, "skipped", (), 0),
        PlannedMessage(topic, 0, 2, "processed", (), 0, failed_order=True),
        PlannedMessage(topic, 0, 3, "processed", (), 0),
    ]
    result = await run_scenario(Scenario(messages, 4, 4), batch_failure=fail, mixed_batch=mixed)
    key = (topic, 0)
    assert not result.violations
    attempted = [[0, 2, 3], [2, 3]] if fail else [[0, 2, 3]]
    assert result.batches == (attempted if mixed else [])
    assert result.calls[key] == ([] if mixed and not fail else [0, 2, 3])
    assert result.finished[key] == [0, 2, 3]
    assert result.stored[key][-1] == 4


@pytest.mark.unit
async def test_mixed_batch_mismatched_header_is_dead_lettered() -> None:
    topic = CHECKOUT_ORDERS_TOPIC
    messages = [
        PlannedMessage(topic, 0, 0, "processed", (), 0),
        PlannedMessage(topic, 0, 1, "processed", (), 0, header_type=OrderFailed.event_type),
        PlannedMessage(topic, 0, 2, "processed", (), 0, failed_order=True),
    ]
    result = await run_scenario(Scenario(messages, 3, 3), batch_failure=False, mixed_batch=True)
    key = (topic, 0)
    assert not result.violations
    assert not result.batches
    assert result.calls[key] == [0, 2]
    assert result.finished[key] == [0, 1, 2]
    assert result.stored[key][-1] == 3


@pytest.mark.unit
@pytest.mark.parametrize("fail", [False, True])
async def test_batch_spans_unsubscribed_offsets(fail: bool) -> None:
    messages = [
        PlannedMessage(CHECKOUT_ORDERS_TOPIC, 0, offset, outcome, (), 0)
        for offset, outcome in enumerate(("processed", "skipped", "processed", "skipped"))
    ]
    result = await run_scenario(Scenario(messages, 4, 4), batch_failure=fail)
    key = messages[0].key
    assert not result.violations
    assert result.batches == [[0, 2]]
    assert result.calls[key] == ([0, 2] if fail else [])
    assert result.stored[key][-1] == 4


@pytest.mark.property
@settings(deadline=None)
@given(scenario=scenarios())
def test_property_13_per_partition_ordering(scenario: Scenario) -> None:
    """**Validates: Requirements 13.3, 13.5**"""
    recorder = asyncio.run(run_scenario(scenario))

    assert recorder.violations == []
    for key, messages in recorder.partitions.items():
        expected_calls = [m.offset for m in messages for _ in range(m.expected_attempts)]
        assert recorder.calls[key] == expected_calls, key
        assert recorder.finished[key] == [m.offset for m in messages if m.outcome != "skipped"]
        assert recorder.stored[key][-1] == messages[-1].offset + 1
