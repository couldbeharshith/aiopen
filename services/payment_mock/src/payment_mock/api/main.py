import asyncio
import random
import time
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import aiohttp
from fastapi import Depends, FastAPI, Request
from pydantic import BaseModel, Field, TypeAdapter

from common.app import create_app, create_router, readiness
from common.auth import AuthSettings, install_auth, load_service_token_verifier, require_service
from common.context import current_correlation_id, new_correlation_id
from common.db import Database, DatabaseSettings
from common.logging import get_logger
from common.problems import ProblemError
from common.server import serve
from common.webhooks import PaymentEvent, WebhookSettings, sign

log = get_logger()
router = create_router(dependencies=[Depends(require_service("checkout"))])


class Settings(DatabaseSettings, AuthSettings, WebhookSettings):
    checkout_webhook_url: str
    decline_rate: float = Field(default=0, ge=0, le=1)
    webhook_min_delay_s: float = Field(default=0.5, ge=0)
    webhook_max_delay_s: float = Field(default=5, ge=0)
    webhook_max_attempts: int = Field(default=8, gt=0)
    webhook_delivery_timeout_s: float = Field(default=3, gt=0)


class Payment(BaseModel):
    amount_paise: int = Field(ge=0)


class Intent(Payment):
    order_id: UUID
    correlation_id: str = Field(min_length=1, max_length=256)


@router.post("/internal/intents")
async def create_batch(
    items: Annotated[list[Intent], Field(min_length=1, max_length=64)], request: Request
) -> list[UUID]:
    """Acknowledge only orders persisted with the requested amount."""
    settings: Settings = request.app.state.settings_payment
    db: Database = request.app.state.db
    ids = [item.order_id for item in items]
    if len(set(ids)) != len(ids):
        raise ProblemError(422, "DUPLICATE_ORDER", "Expected distinct order IDs.")
    async with db.transaction() as conn:
        rows = await conn.fetch(
            """INSERT INTO intents(order_id,amount_paise,correlation_id,status,deliver_at)
               SELECT id,amount,correlation,
                 CASE WHEN random() < $4 THEN 'DECLINED' ELSE 'CAPTURED' END,
                 now()+($5::float8+random()*$6::float8)*interval '1 second'
               FROM unnest($1::uuid[],$2::bigint[],$3::text[]) AS t(id,amount,correlation)
               ORDER BY id ON CONFLICT DO NOTHING RETURNING order_id""",
            ids,
            [item.amount_paise for item in items],
            [item.correlation_id for item in items],
            settings.decline_rate,
            settings.webhook_min_delay_s,
            settings.webhook_max_delay_s - settings.webhook_min_delay_s,
        )
        if len(rows) == len(ids):
            return ids
        # A separate statement sees concurrent inserts that won the conflict.
        existing = await conn.fetch(
            "SELECT order_id,amount_paise FROM intents WHERE order_id=ANY($1::uuid[])", ids
        )
        amounts = {r["order_id"]: r["amount_paise"] for r in existing}
        return [item.order_id for item in items if amounts.get(item.order_id) == item.amount_paise]


@router.post("/internal/intents/{order_id}")
async def create_intent(order_id: UUID, body: Payment, request: Request):
    settings: Settings = request.app.state.settings_payment
    db: Database = request.app.state.db
    delay = random.uniform(settings.webhook_min_delay_s, settings.webhook_max_delay_s)
    outcome = "DECLINED" if random.random() < settings.decline_rate else "CAPTURED"
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            """INSERT INTO intents(order_id, amount_paise, status, correlation_id, deliver_at)
               VALUES ($1,$2,$3,$4,now()+$5*interval '1 second') ON CONFLICT DO NOTHING
               RETURNING amount_paise, status""",
            order_id,
            body.amount_paise,
            outcome,
            current_correlation_id() or new_correlation_id(),
            delay,
        )
        if row is None:
            row = await conn.fetchrow("SELECT * FROM intents WHERE order_id=$1", order_id)
        if not row or row["amount_paise"] != body.amount_paise:
            raise ProblemError(409, "AMOUNT_MISMATCH", "Payment amount changed.")
        return {"status": row["status"]}


@router.post("/internal/intents/{order_id}/cancel")
async def cancel(order_id: UUID, body: Payment, request: Request):
    db: Database = request.app.state.db
    # A cancellation may beat a delayed create. Keep a tombstone to prevent a later charge.
    async with db.acquire() as conn:
        status = await conn.fetchval(
            """INSERT INTO intents(order_id,amount_paise,status,correlation_id)
               VALUES ($1,$2,'CANCELLED',$3)
               ON CONFLICT(order_id) DO UPDATE SET deliver_at=NULL,
                 status=CASE WHEN intents.status='CAPTURED' THEN 'REFUNDED' ELSE intents.status END
               WHERE intents.amount_paise=excluded.amount_paise RETURNING status""",
            order_id,
            body.amount_paise,
            current_correlation_id() or new_correlation_id(),
        )
        if not status:
            raise ProblemError(409, "AMOUNT_MISMATCH", "Payment amount changed.")
        return {"status": status}


events = TypeAdapter(list[PaymentEvent])


def callback_event(row):
    return PaymentEvent(
        event_id=row["event_id"],
        order_id=row["order_id"],
        amount_paise=row["amount_paise"],
        type="payment.succeeded" if row["status"] == "CAPTURED" else "payment.failed",
    )


async def deliver(client, settings, row):
    event = callback_event(row)
    body = event.model_dump_json().encode()
    headers = {
        "Content-Type": "application/json",
        "X-Correlation-ID": row["correlation_id"],
        "X-Signature": sign(settings.webhook_secret, body, int(time.time())),
    }
    try:
        async with client.post(
            settings.checkout_webhook_url, data=body, headers=headers, allow_redirects=False
        ) as response:
            if not 200 <= response.status < 300:
                raise aiohttp.ClientError()
    except (aiohttp.ClientError, TimeoutError):
        log.warning(
            "payment.callback_failed",
            order_id=str(event.order_id),
            attempt=row["attempts"],
            correlation_id=row["correlation_id"],
        )
        if row["attempts"] < settings.webhook_max_attempts:
            return
    return event.order_id


async def deliver_due(client, settings, rows):
    captures = [r for r in rows if r["status"] == "CAPTURED"]
    completed = []
    if len(captures) > 1:
        body = events.dump_json([callback_event(r) for r in captures])
        headers = {
            "Content-Type": "application/json",
            "X-Signature": sign(settings.webhook_secret, body, int(time.time())),
            "X-Correlation-ID": captures[0]["correlation_id"],
        }
        # Only an explicit conflict needs individual retries. A slow checkout
        # must not turn one timed-out request into 64 more simultaneous calls.
        retry_single = False
        try:
            async with client.post(
                settings.checkout_webhook_url, data=body, headers=headers, allow_redirects=False
            ) as response:
                if response.status == 204:
                    completed = [r["order_id"] for r in captures]
                elif response.status == 409:
                    retry_single = True
                else:
                    log.warning("payment.batch_retry", size=len(captures), status=response.status)
        except (aiohttp.ClientError, TimeoutError):
            log.warning("payment.batch_retry", size=len(captures))
        if not retry_single:
            if not completed:
                # Exhausted intents follow the order's timeout and refund path.
                limit = settings.webhook_max_attempts
                completed = [r["order_id"] for r in captures if r["attempts"] >= limit]
            rows = [r for r in rows if r["status"] != "CAPTURED"]
    for start in range(0, len(rows), 8):
        chunk = rows[start : start + 8]
        results = await asyncio.gather(*(deliver(client, settings, row) for row in chunk))
        completed.extend(item for item in results if item is not None)
    return completed


async def dispatch(db, settings):
    completed = []
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=settings.webhook_delivery_timeout_s)
    ) as client:
        while True:
            try:
                async with db.acquire() as conn:
                    # Look up acknowledgements by primary key. A "deliver_at IS NOT NULL"
                    # filter can make a cached idle-time plan scan every outstanding intent.
                    rows = await conn.fetch(
                        """WITH acknowledged AS (
                             UPDATE intents SET deliver_at=NULL
                             WHERE order_id=ANY($2::uuid[])
                           )
                           UPDATE intents SET attempts=attempts+1,
                           deliver_at=now()+greatest($1::float8,least(60,2^attempts))
                             *interval '1 second'
                           WHERE order_id IN (SELECT order_id FROM intents WHERE deliver_at<=now()
                             AND NOT (order_id=ANY($2::uuid[]))
                             ORDER BY deliver_at LIMIT 64 FOR UPDATE SKIP LOCKED)
                           RETURNING *""",
                        settings.webhook_delivery_timeout_s + 1,
                        completed,
                    )
                # A crash before the next lease replays the same signed event after expiry.
                completed = []
                if rows:
                    completed = await deliver_due(client, settings, rows)
                else:
                    await asyncio.sleep(0.05)
            except Exception:
                log.exception("payment.dispatch_error")
                await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()  # pyright: ignore[reportCallIssue]
    install_auth(app, service_verifier=load_service_token_verifier(settings, "payment-mock"))
    db = await Database.open(settings, application_name="payment-mock", stateless=True)
    app.state.db = db
    app.state.settings_payment = settings
    readiness(app).add("postgres", db.ping)
    tasks = [asyncio.create_task(dispatch(db, settings)) for _ in range(2)]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await db.close()


app = create_app("payment-mock", [router], lifespan, title="Payment Mock")


def run() -> None:
    serve("payment_mock.api.main:app")
