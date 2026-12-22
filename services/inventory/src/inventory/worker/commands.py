from typing import Final

from common.db import Database
from common.events import ConfirmReservation, ReleaseReservation
from common.inbox import Inbox
from common.kafka.consumer import ConsumedEvent, Subscription

CONSUMER_GROUP: Final = "inventory-commands"
CONFIRM_TYPE: Final = ConfirmReservation.event_type
RELEASE_TYPE: Final = ReleaseReservation.event_type

_CONFIRM = "SELECT outcome FROM inventory.confirm_reservation($1, $2, $3, $4, $5, $6)"
_RELEASE = "SELECT outcome FROM inventory.release_reservation($1, $2, $3, $4, $5, $6)"


class InventoryCommandHandler:
    """Applies checkout commands: inbox claim, transition and outbox event in one transaction."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def subscription(self) -> Subscription:
        return Subscription(frozenset({CONFIRM_TYPE, RELEASE_TYPE}), self.handle)

    async def handle(self, event: ConsumedEvent) -> None:
        envelope = event.envelope
        data = envelope.data
        trace = (envelope.correlation_id, str(envelope.id), event.headers.get("traceparent"))
        async with self._db.transaction() as conn:
            if not await Inbox.claim(conn, CONSUMER_GROUP, envelope.id):
                return
            if isinstance(data, ConfirmReservation):
                await conn.fetchrow(
                    _CONFIRM, data.reservation_id, data.order_id, data.allow_rereserve, *trace
                )
            elif isinstance(data, ReleaseReservation):
                await conn.fetchrow(
                    _RELEASE, data.reservation_id, data.order_id, data.reason, *trace
                )
