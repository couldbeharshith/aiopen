from asyncpg import Record
from prometheus_client import Counter

from common import events
from common.db import Connection, Database
from common.inbox import Inbox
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


async def emit(conn: Connection, order: Record, reason: str | None = None):
    status = order["status"]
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
    for message in messages:
        await OutboxWriter.add(
            conn,
            events.make_envelope(
                message,
                source="checkout",
                correlation_id=order["correlation_id"],
                aggregate_version=order["version"],
            ),
        )


async def transition(conn: Connection, order: Record, status: str, reason: str | None = None):
    # All inputs serialize on this order. Changing version invalidates in-flight HTTP actions.
    action = "cancel" if status in ("FAILED", "EXPIRED") else None
    updated = await conn.fetchrow(
        """UPDATE orders SET status=$2, version=version+1, action=$3,
           run_at=CASE WHEN $3::text IS NULL THEN NULL ELSE now() END
           WHERE id=$1 AND version=$4 RETURNING *""",
        order["id"],
        status,
        action,
        order["version"],
    )
    if updated:
        transitions.labels(status).inc()
        await emit(conn, updated, reason)


async def payment_received(db: Database, event: PaymentEvent):
    async with db.transaction() as conn:
        order = await conn.fetchrow(
            """SELECT *, deadline<=clock_timestamp() AS overdue FROM orders
               WHERE id=$1 FOR UPDATE""",
            event.order_id,
        )
        if not order:
            raise ProblemError(404, "NOT_FOUND", "Unknown order.")
        if event.amount_paise != order["amount_paise"]:
            raise ProblemError(409, "AMOUNT_MISMATCH", "Incorrect payment amount.")
        if not await Inbox.claim(conn, "payments", event.event_id):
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
            if not await Inbox.claim(conn, GROUP, event.envelope.id):
                return
            order = await conn.fetchrow(
                "SELECT * FROM orders WHERE id=$1 AND reservation_id=$2 FOR UPDATE",
                data.order_id,
                data.reservation_id,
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
    )
