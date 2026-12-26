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


# Lock by ID before checking status. Filtering early can scan the entire expiry index.
# Only the all-fresh, single-SKU case can take this path. Every version still
# needs its own stock snapshot, even though the counter row is updated once.
_CONFIRM_GROUP = """
WITH incoming AS (
    SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::uuid[], $5::text[])
        WITH ORDINALITY AS x(rid, oid, correlation, eid, trace, pos)
), locked AS MATERIALIZED (
    SELECT r.id, r.order_id, r.status, r.user_id, r.store_id, r.product_id, r.qty, r.epoch,
        x.pos, x.correlation, x.eid, x.trace
    FROM reservations r JOIN incoming x ON r.id=x.rid AND r.order_id=x.oid
    ORDER BY r.id FOR UPDATE OF r
), totals AS (
    SELECT store_id, product_id, epoch, sum(qty)::int AS units, count(*) AS n
    FROM locked WHERE status='PENDING_PAYMENT'
    GROUP BY store_id, product_id, epoch HAVING count(*)=cardinality($1)
), claimed AS (
    INSERT INTO inbox(consumer,event_id)
    SELECT $6,eid FROM locked WHERE EXISTS(SELECT FROM totals)
    ON CONFLICT DO NOTHING RETURNING event_id
), stock AS (
    UPDATE inventory i SET held=held-t.units, confirmed=confirmed+t.units,
        version=version+t.n, updated_at=now()
    FROM totals t WHERE i.store_id=t.store_id AND i.product_id=t.product_id
        AND i.epoch=t.epoch AND (SELECT count(*) FROM claimed)=t.n
    RETURNING i.*
), changed AS (
    UPDATE reservations SET status='CONFIRMED',updated_at=now()
    FROM locked l WHERE reservations.id=l.id AND EXISTS(SELECT FROM stock)
    RETURNING l.*
), snapshots AS (
    SELECT l.*, uuidv7() AS event_id, coalesce(nullif(l.correlation,''),uuidv7()::text) AS cid,
        (sum(l.qty) OVER w-l.qty)::int AS remaining, row_number() OVER w-1 AS later
    FROM changed l
    WINDOW w AS (ORDER BY pos DESC)
)
INSERT INTO outbox(topic,key,event_type,payload,headers)
SELECT 'inventory.events.v1', s.store_id||':'||s.product_id, 'reservation.confirmed',
    jsonb_build_object(
        'id',r.event_id, 'type','reservation.confirmed', 'source','inventory', 'time',now(),
        'correlation_id',r.cid, 'causation_id',r.eid, 'schema_version',1,
        'aggregate_id',s.store_id||':'||s.product_id, 'aggregate_version',s.version-r.later,
        'data',jsonb_build_object(
            'reservation_id',r.id, 'order_id',r.order_id, 'user_id',r.user_id,
            'qty',r.qty, 'rereserved',false, 'store_id',s.store_id, 'product_id',s.product_id,
            'stock',jsonb_build_object(
                'total',s.total, 'available',s.available, 'held',s.held+r.remaining,
                'confirmed',s.confirmed-r.remaining,
                'version',s.version-r.later, 'epoch',s.epoch))),
    jsonb_strip_nulls(jsonb_build_object(
        'event_type','reservation.confirmed', 'event_id',r.event_id, 'correlation_id',r.cid,
        'schema_version','1', 'has_order','1', 'traceparent',nullif(r.trace,'')))
FROM snapshots r CROSS JOIN stock s ORDER BY r.pos
"""


class _RetryIndividually(Exception):
    pass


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
        if query == _CONFIRM and len(group) > 1:
            args = [self.arguments(event) for event in group]
            if len({a[0] for a in args}) == len(args):
                try:
                    async with self._db.transaction() as conn:
                        result = await conn.execute(
                            _CONFIRM_GROUP,
                            *([a[i] for a in args] for i in (0, 1, 3, 7, 5)),
                            CONSUMER_GROUP,
                        )
                        if result != f"INSERT 0 {len(args)}":
                            raise _RetryIndividually
                    return
                except _RetryIndividually:
                    pass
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
