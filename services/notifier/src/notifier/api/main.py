from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Request

from common.app import create_app, create_router, readiness
from common.auth import AuthSettings, CurrentUser, install_auth, load_access_token_verifier
from common.db import Database, DatabaseSettings
from common.kafka.consumer import ConsumedEvent, Subscription
from common.kafka.settings import KafkaSettings
from common.server import serve
from common.subscriber import subscribe


class Settings(AuthSettings, DatabaseSettings, KafkaSettings):
    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()  # pyright: ignore[reportCallIssue]
    install_auth(app, access_verifier=load_access_token_verifier(settings))
    db = await Database.open(settings, application_name="notifier", stateless=True)
    app.state.db = db
    readiness(app).add("postgres", db.ping)

    async def record(event: ConsumedEvent):
        envelope = event.envelope
        data = envelope.data
        async with db.acquire() as conn:
            await conn.execute(
                """INSERT INTO notifications VALUES ($1,$2,$3,$4,$5,$6)
                   ON CONFLICT(event_id) DO NOTHING""",
                envelope.id,
                data.user_id,
                envelope.type,
                data.reservation_id,
                data.order_id,
                envelope.time,
            )

    types = frozenset(
        {
            "order.confirmed",
            "order.failed",
            "order.refunded",
            "order.expired",
            "reservation.expired",
        }
    )
    try:
        async with subscribe(
            settings.kafka_bootstrap_servers, "notifier", Subscription(types, record)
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
