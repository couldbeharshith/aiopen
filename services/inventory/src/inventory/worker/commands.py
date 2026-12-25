from typing import Final

from common.db import Database
from common.events import ConfirmReservation, ReleaseReservation
from common.kafka.consumer import ConsumedEvent, Subscription

CONSUMER_GROUP: Final = "inventory-commands"
CONFIRM_TYPE: Final = ConfirmReservation.event_type
RELEASE_TYPE: Final = ReleaseReservation.event_type

# A duplicate yields no input row, so PostgreSQL never calls the transition function.
_CLAIM = """
WITH claimed AS (
    INSERT INTO inbox(consumer,event_id) VALUES ($7,$8)
    ON CONFLICT DO NOTHING RETURNING event_id
)
"""
_CONFIRM = _CLAIM + "SELECT (inventory.confirm_reservation($1,$2,$3,$4,$5,$6)).outcome FROM claimed"
_RELEASE = _CLAIM + "SELECT (inventory.release_reservation($1,$2,$3,$4,$5,$6)).outcome FROM claimed"


class InventoryCommandHandler:
    """Applies checkout commands: inbox claim, transition and outbox event in one transaction."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def subscription(self) -> Subscription:
        return Subscription(frozenset({CONFIRM_TYPE, RELEASE_TYPE}), self.handle, batch=self.batch)

    async def handle(self, event: ConsumedEvent) -> None:
        await self.batch([event])

    async def batch(self, group: list[ConsumedEvent]) -> None:
        query = _CONFIRM if isinstance(group[0].envelope.data, ConfirmReservation) else _RELEASE
        async with self._db.acquire() as conn:
            await conn.executemany(query, [self.arguments(event) for event in group])

    @staticmethod
    def arguments(event: ConsumedEvent):
        envelope = event.envelope
        data = envelope.data
        trace = (envelope.correlation_id, str(envelope.id), event.headers.get("traceparent"))
        if isinstance(data, ConfirmReservation):
            argument = data.allow_rereserve
        elif isinstance(data, ReleaseReservation):
            argument = data.reason
        else:
            raise ValueError("Unknown inventory command")
        return data.reservation_id, data.order_id, argument, *trace, CONSUMER_GROUP, envelope.id
