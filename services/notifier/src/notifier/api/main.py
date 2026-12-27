from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Request

from common.app import create_app, create_router, readiness
from common.auth import AuthSettings, CurrentUser, install_auth, load_access_token_verifier
from common.db import Database, DatabaseSettings
from common.events import OrderConfirmed, StockSold
from common.kafka.consumer import ConsumedEvent, Subscription
from common.kafka.settings import KafkaSettings
from common.server import serve
from common.subscriber import subscribe


class Settings(AuthSettings, DatabaseSettings, KafkaSettings):
    pass


async def record_notifications(db: Database, group: list[ConsumedEvent]) -> None:
    """Store a contiguous Kafka batch in one durable, idempotent statement."""
    if not group:
        return
    rows = []
    for event in group:
        e = event.envelope
        if isinstance(e.data, StockSold):
            # The order ID stays stable even if the sales are regrouped during replay.
            rows.extend(
                (
                    sale.order_id,
                    sale.user_id,
                    OrderConfirmed.event_type,
                    sale.reservation_id,
                    sale.order_id,
                    e.time,
                )
                for sale in e.data.sales
            )
        else:
            rows.append(
                (e.id, e.data.user_id, e.type, e.data.reservation_id, e.data.order_id, e.time)
            )
    # Ordinality preserves first-write-wins even if a duplicate ID occurs in this batch.
    # Sort equivalent IDs together while acquiring unique-index locks consistently.
    async with db.acquire() as conn:
        await conn.execute(
            """INSERT INTO notifications(event_id,user_id,type,reservation_id,order_id,occurred_at)
               SELECT event_id,user_id,type,reservation_id,order_id,occurred_at
               FROM unnest($1::uuid[],$2::uuid[],$3::text[],$4::uuid[],$5::uuid[],$6::timestamptz[])
               WITH ORDINALITY AS n(event_id,user_id,type,reservation_id,order_id,occurred_at,pos)
               ORDER BY event_id,pos ON CONFLICT(event_id) DO NOTHING""",
            *zip(*rows, strict=True),
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()  # pyright: ignore[reportCallIssue]
    install_auth(app, access_verifier=load_access_token_verifier(settings))
    db = await Database.open(settings, application_name="notifier", stateless=True)
    app.state.db = db
    readiness(app).add("postgres", db.ping)

    async def batch(group: list[ConsumedEvent]):
        await record_notifications(db, group)

    async def record(event: ConsumedEvent):
        await batch([event])

    types = frozenset(
        {
            "order.confirmed",
            StockSold.event_type,
            "order.failed",
            "order.refunded",
            "order.expired",
            "reservation.expired",
        }
    )
    try:
        async with subscribe(
            settings.kafka_bootstrap_servers, "notifier", Subscription(types, record, batch=batch)
        ) as task:

            async def check_consumer():
                if task.done():
                    raise RuntimeError("notification consumer stopped")

            readiness(app).add("consumer", check_consumer)
            yield
    finally:
        await db.close()


router = create_router()


@router.get("/api/notifications")
async def notifications(request: Request, user: CurrentUser):
    db: Database = request.app.state.db
    async with db.acquire() as conn:
        rows = await conn.fetch(
            """SELECT event_id,type,reservation_id,order_id,occurred_at FROM notifications
               WHERE user_id=$1 ORDER BY occurred_at DESC,event_id DESC LIMIT 50""",
            UUID(user.sub),
        )
    return {"notifications": [dict(row) for row in rows]}


app = create_app("notifier", [router], lifespan, title="Notifications")


def run() -> None:
    serve("notifier.api.main:app")
