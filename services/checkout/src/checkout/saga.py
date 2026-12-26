from asyncpg import Record
from prometheus_client import Counter

from common import events
from common.context import current_trace_context
from common.db import Connection, Database
from common.kafka.consumer import ConsumedEvent, Subscription
from common.outbox import OutboxWriter
from common.problems import ProblemError
from common.webhooks import PaymentEvent

transitions = Counter("order_transitions", "Order state transitions", ["status"])
GROUP = "checkout-saga"
ORDER_EVENTS = {
    "CONFIRMED": events.OrderConfirmed,
    "FAILED": events.OrderFailed,
    "EXPIRED": events.OrderExpired,
    "REFUNDED": events.OrderRefunded,
}


def transition_events(order: Record, status: str, reason: str | None, version: int):
    sku = {
        "store_id": order["store_id"],
        "product_id": order["product_id"],
        "reservation_id": order["reservation_id"],
        "order_id": order["id"],
    }
    messages: list[events.EventData] = []
    if status in ORDER_EVENTS:
        messages.append(
            ORDER_EVENTS[status](
                **sku,
                user_id=order["user_id"],
                qty=order["qty"],
                amount_paise=order["amount_paise"],
                status=status,
                reason=reason,
            )
        )
    if status == "CONFIRMING":
        messages.append(events.ConfirmReservation(**sku))
    elif status in ("FAILED", "EXPIRED"):
        messages.append(events.ReleaseReservation(**sku, reason=reason or status))
    return [
        events.make_envelope(
            message,
            source="checkout",
            correlation_id=order["correlation_id"],
            aggregate_version=version,
        )
        for message in messages
    ]


async def transition(conn: Connection, order: Record, status: str, reason: str | None = None):
    # All inputs serialize on this order. Changing version invalidates in-flight HTTP actions.
    action = "cancel" if status in ("FAILED", "EXPIRED") else None
    primary, *extra = transition_events(order, status, reason, order["version"] + 1)
    updated = await conn.fetchval(
        """WITH changed AS (
             UPDATE orders SET status=$2, version=version+1, action=$3,
               run_at=CASE WHEN $3::text IS NULL THEN NULL ELSE now() END
             WHERE id=$1 AND version=$4 RETURNING id
           )
           INSERT INTO outbox(topic,key,event_type,payload,headers)
           SELECT $5,$6,$7,$8,$9 FROM changed RETURNING id""",
        order["id"],
        status,
        action,
        order["version"],
        primary.topic,
        primary.partition_key,
        primary.type,
        primary.to_bytes(),
        primary.kafka_headers(),
    )
    if updated is not None:
        transitions.labels(status).inc()
        for message in extra:
            await OutboxWriter.add(conn, message)


async def settle_captures(db: Database, batch: list[PaymentEvent]) -> None:
    # Only fresh captures can share a transaction. A conflict rolls back the whole
    # batch so the provider can retry individually through the compensation path.
    if len({event.event_id for event in batch}) != len(batch):
        raise ProblemError(409, "RETRY_SINGLE", "Repeated payment event ID.")
    if any(event.type != "payment.succeeded" for event in batch):
        raise ProblemError(409, "RETRY_SINGLE", "Deliver failures individually.")
    async with db.transaction() as conn:
        rows = await conn.fetch(
            """WITH incoming AS (
                 SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::bigint[])
                   AS p(id,event_id,amount)
               ), locked AS (
                 SELECT o.id,o.status,p.event_id FROM orders o JOIN incoming p USING(id)
                 WHERE o.amount_paise=p.amount
                 ORDER BY o.id FOR UPDATE OF o
               ), claimed AS (
                 INSERT INTO inbox(consumer,event_id)
                 SELECT 'payments',event_id FROM locked
                 WHERE status='PENDING_PAYMENT' ORDER BY event_id
                 ON CONFLICT DO NOTHING RETURNING event_id
               )
               UPDATE orders o SET status='CONFIRMING', version=version+1,
                 action=NULL, run_at=NULL
               FROM locked JOIN claimed USING(event_id)
               WHERE o.id=locked.id AND o.deadline>clock_timestamp()
               RETURNING o.*""",
            [event.order_id for event in batch],
            [event.event_id for event in batch],
            [event.amount_paise for event in batch],
        )
        if len(rows) != len(batch):
            raise ProblemError(409, "RETRY_SINGLE", "Retry each payment individually.")
        await publish_batch(conn, rows, "CONFIRMING")
    transitions.labels("CONFIRMING").inc(len(rows))


async def publish_batch(conn: Connection, rows: list[Record], status: str):
    trace = current_trace_context()
    headers = {"traceparent": trace.traceparent} if trace else {}
    commands = [transition_events(row, status, None, row["version"])[0] for row in rows]
    await conn.execute(
        """INSERT INTO outbox(topic,key,event_type,payload,headers)
           SELECT e.*, $5::json FROM unnest($1::text[], $2::text[], $3::text[], $4::json[]) e""",
        [c.topic for c in commands],
        [c.partition_key for c in commands],
        [c.type for c in commands],
        [c.to_bytes() for c in commands],
        headers,
    )


async def payment_received(db: Database, event: PaymentEvent):
    async with db.transaction() as conn:
        order = await conn.fetchrow(
            """WITH locked AS (
                 SELECT * FROM orders WHERE id=$1 FOR UPDATE
               ), claimed AS (
                 INSERT INTO inbox(consumer,event_id)
                 SELECT 'payments',$2 FROM locked WHERE amount_paise=$3
                 ON CONFLICT DO NOTHING RETURNING event_id
               )
               SELECT locked.*, deadline<=clock_timestamp() AS overdue,
                      EXISTS(SELECT FROM claimed) AS claimed FROM locked""",
            event.order_id,
            event.event_id,
            event.amount_paise,
        )
        if not order:
            raise ProblemError(404, "NOT_FOUND", "Unknown order.")
        if event.amount_paise != order["amount_paise"]:
            raise ProblemError(409, "AMOUNT_MISMATCH", "Incorrect payment amount.")
        if not order["claimed"]:
            return
        if order["status"] == "PENDING_PAYMENT":
            if order["overdue"]:
                await transition(conn, order, "EXPIRED", "payment_timeout")
            elif event.type == "payment.succeeded":
                await transition(conn, order, "CONFIRMING")
            else:
                await transition(conn, order, "FAILED", "declined")
        elif order["status"] in ("EXPIRED", "FAILED") and event.type == "payment.succeeded":
            await conn.execute(
                "UPDATE orders SET action='cancel',run_at=now() WHERE id=$1", event.order_id
            )


def inventory_subscription(db: Database) -> Subscription:
    async def receive(event: ConsumedEvent):
        data = event.envelope.data
        async with db.transaction() as conn:
            order = await conn.fetchrow(
                """WITH claimed AS (
                     INSERT INTO inbox(consumer,event_id) VALUES ($3,$4)
                     ON CONFLICT DO NOTHING RETURNING event_id
                   )
                   SELECT * FROM orders WHERE id=$1 AND reservation_id=$2
                     AND EXISTS(SELECT FROM claimed) FOR UPDATE""",
                data.order_id,
                data.reservation_id,
                GROUP,
                event.envelope.id,
            )
            if not order or order["status"] not in ("PENDING_PAYMENT", "CONFIRMING"):
                return
            if isinstance(data, events.ReservationConfirmed):
                if order["status"] == "CONFIRMING":
                    await transition(conn, order, "CONFIRMED")
            elif isinstance(data, events.ReservationExpired):
                await transition(conn, order, "EXPIRED", "hold_expired")
            else:
                await transition(conn, order, "FAILED", data.reason)

    async def receive_batch(group: list[ConsumedEvent]) -> None:
        if not isinstance(group[0].envelope.data, events.ReservationConfirmed):
            for event in group:
                await receive(event)
            return
        async with db.transaction() as conn:
            rows = await conn.fetch(
                """WITH incoming AS (
                     SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::uuid[])
                       AS i(id,reservation_id,event_id)
                   ), claimed AS (
                     INSERT INTO inbox(consumer,event_id)
                     SELECT $4,event_id FROM incoming ON CONFLICT DO NOTHING RETURNING event_id
                   )
                   UPDATE orders o SET status='CONFIRMED',version=version+1
                   FROM incoming i JOIN claimed USING(event_id)
                   WHERE o.id=i.id AND o.reservation_id=i.reservation_id AND o.status='CONFIRMING'
                   RETURNING o.*""",
                [event.envelope.data.order_id for event in group],
                [event.envelope.data.reservation_id for event in group],
                [event.envelope.id for event in group],
                GROUP,
            )
            if rows:
                await publish_batch(conn, rows, "CONFIRMED")
        transitions.labels("CONFIRMED").inc(len(rows))

    return Subscription(
        frozenset(
            {
                "reservation.confirmed",
                "reservation.expired",
                "reservation.released",
                "reservation.confirm_failed",
            }
        ),
        receive,
        {"has_order": "1"},
        batch=receive_batch,
    )
