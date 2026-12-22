import asyncio
from collections import Counter
from collections.abc import AsyncGenerator, Iterator
from dataclasses import dataclass
from uuid import UUID

import asyncpg
import pytest
import pytest_asyncio
from hypothesis import given, settings
from hypothesis import strategies as st
from testcontainers.community.postgres import PostgresContainer

from common.db import Database, init_connection
from common.inbox import INBOX_DDL, Inbox

POSTGRES_IMAGE = "postgres:18.7"
CONSUMERS = ("notifier", "restock")
ACCOUNTS = ("store-1", "store-2", "store-3")

SIDE_EFFECT_DDL = """
CREATE TABLE applied (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  payload jsonb NOT NULL);
CREATE TABLE balances (
  consumer text NOT NULL,
  account text NOT NULL,
  total bigint NOT NULL,
  PRIMARY KEY (consumer, account));
"""

_RECORD = "INSERT INTO applied (consumer, event_id, payload) VALUES ($1, $2, $3)"
_ADD = """
INSERT INTO balances (consumer, account, total) VALUES ($1, $2, $3)
ON CONFLICT (consumer, account) DO UPDATE SET total = balances.total + EXCLUDED.total
"""

type Pair = tuple[str, UUID]


@dataclass(frozen=True)
class Event:
    id: UUID
    account: str
    amount: int


@dataclass(frozen=True)
class Delivery:
    consumer: str
    event: Event
    fails: bool

    @property
    def pair(self) -> Pair:
        return self.consumer, self.event.id


@dataclass(frozen=True)
class Scenario:
    events: list[Event]
    rounds: list[list[Delivery]]


class HandlerFailed(Exception):
    """Raised after the side effect so the whole transaction rolls back."""


async def handle(db: Database, delivery: Delivery) -> bool:
    """A consumer handler with a non-idempotent side effect, guarded only by the Inbox."""
    event = delivery.event
    async with db.transaction() as conn:
        if not await Inbox.claim(conn, delivery.consumer, event.id):
            return False
        payload = {"account": event.account, "amount": event.amount}
        await conn.execute(_RECORD, delivery.consumer, event.id, payload)
        await conn.execute(_ADD, delivery.consumer, event.account, event.amount)
        if delivery.fails:
            raise HandlerFailed(delivery)
    return True


@st.composite
def scenarios(draw: st.DrawFn) -> Scenario:
    ids = draw(st.lists(st.uuids(), min_size=1, max_size=6, unique=True))
    events = [
        Event(event_id, draw(st.sampled_from(ACCOUNTS)), draw(st.integers(1, 10_000)))
        for event_id in ids
    ]
    deliveries = st.builds(
        Delivery,
        consumer=st.sampled_from(CONSUMERS),
        event=st.sampled_from(events),
        fails=st.booleans(),
    )
    rounds = draw(st.lists(st.lists(deliveries, min_size=1, max_size=4), min_size=1, max_size=8))
    return Scenario(events, rounds)


@pytest.fixture(scope="module")
def postgres_url() -> Iterator[str]:
    container = PostgresContainer(POSTGRES_IMAGE, driver=None).with_command(
        "-c fsync=off -c synchronous_commit=off -c full_page_writes=off"
    )
    with container as postgres:
        yield postgres.get_connection_url()


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def database(postgres_url: str) -> AsyncGenerator[Database]:
    pool = await asyncpg.create_pool(postgres_url, min_size=1, max_size=8, init=init_connection)
    db = Database(pool, acquire_timeout_s=10)
    async with db.acquire() as conn:
        await conn.execute(INBOX_DDL + SIDE_EFFECT_DDL)
    yield db
    await db.close()


@pytest.mark.property
@pytest.mark.integration
@settings(deadline=None)
@given(scenario=scenarios())
async def test_property_12_inbox_applies_each_event_once_per_consumer(
    database: Database, scenario: Scenario
) -> None:
    """**Validates: Requirements 13.1, 20.1, 26.3**"""
    async with database.acquire() as conn:
        await conn.execute("TRUNCATE inbox, applied, balances")

    committed: set[Pair] = set()
    applied: Counter[Pair] = Counter()
    for deliveries in scenario.rounds:
        results = await asyncio.gather(
            *(handle(database, delivery) for delivery in deliveries), return_exceptions=True
        )
        for delivery, result in zip(deliveries, results, strict=True):
            if isinstance(result, BaseException) and not isinstance(result, HandlerFailed):
                raise result
            if delivery.pair in committed:
                assert result is False, "a duplicate of a processed event must be skipped"
            elif result is True:
                assert not delivery.fails
                applied[delivery.pair] += 1
            elif delivery.fails:
                assert isinstance(result, HandlerFailed) or result is False
        committed |= set(applied)

    expected = {
        delivery.pair
        for deliveries in scenario.rounds
        for delivery in deliveries
        if not delivery.fails
    }
    assert set(applied) == expected
    assert all(count == 1 for count in applied.values())

    events = {event.id: event for event in scenario.events}
    expected_totals: Counter[tuple[str, str]] = Counter()
    for consumer, event_id in expected:
        expected_totals[consumer, events[event_id].account] += events[event_id].amount

    async with database.acquire() as conn:
        claims = await conn.fetch("SELECT consumer, event_id FROM inbox")
        effects = await conn.fetch("SELECT consumer, event_id, payload FROM applied")
        balances = await conn.fetch("SELECT consumer, account, total FROM balances")

    assert {(row["consumer"], row["event_id"]) for row in claims} == expected
    assert Counter((row["consumer"], row["event_id"]) for row in effects) == Counter(expected)
    for row in effects:
        event = events[row["event_id"]]
        assert row["payload"] == {"account": event.account, "amount": event.amount}
    totals = {(row["consumer"], row["account"]): row["total"] for row in balances}
    assert totals == dict(expected_totals)
