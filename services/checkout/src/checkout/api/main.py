from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated
from uuid import UUID

import aiohttp
from fastapi import Depends, FastAPI, Header, Request, Response
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from checkout.saga import payment_received, settle_captures
from common.app import create_app, create_router, readiness
from common.auth import (
    AuthSettings,
    CurrentUser,
    install_auth,
    load_access_token_verifier,
    load_service_token_signer,
)
from common.context import current_correlation_id, new_correlation_id
from common.db import Database, DatabaseSettings
from common.events import OrderCreated, make_envelope, order_id_for
from common.limits import Limits
from common.problems import ProblemError
from common.server import serve
from common.webhooks import PaymentEvent, WebhookSettings, verify


class Settings(DatabaseSettings, AuthSettings, WebhookSettings):
    inventory_internal_url: str
    inventory_attach_timeout_ms: int = Field(default=800, gt=0)
    reservation_grace_s: int = Field(default=60, ge=0)


class Checkout(BaseModel):
    reservation_id: UUID


class Order(BaseModel):
    id: UUID
    reservation_id: UUID
    status: str
    amount_paise: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()  # pyright: ignore[reportCallIssue]
    install_auth(app, access_verifier=load_access_token_verifier(settings))
    app.state.signer = load_service_token_signer(settings, "checkout")
    app.state.checkout = settings
    app.state.limits = Limits()
    db = await Database.open(settings, application_name="checkout-api", stateless=True)
    app.state.db = db
    readiness(app).add("postgres", db.ping)
    try:
        async with aiohttp.ClientSession(
            base_url=settings.inventory_internal_url,
            timeout=aiohttp.ClientTimeout(total=settings.inventory_attach_timeout_ms / 1000),
        ) as client:
            app.state.inventory = client
            yield
    finally:
        await app.state.limits.redis.aclose()
        await db.close()


router = create_router()


async def attach(state, reservation_id, order_id, user_id, correlation):
    headers = state.signer.authorization_header("inventory")
    headers["X-Correlation-ID"] = correlation
    try:
        async with state.inventory.post(
            f"/internal/reservations/{reservation_id}/attach",
            json={"order_id": str(order_id), "user_id": str(user_id)},
            headers=headers,
            allow_redirects=False,
        ) as response:
            if response.status == 404:
                raise ProblemError(404, "NOT_FOUND", "Unknown reservation.")
            if response.status == 409:
                raise ProblemError(409, "RESERVATION_NOT_ACTIVE", "Reservation no longer active.")
            if response.status == 429:
                raise ProblemError(
                    429, "OVERLOADED", "Retry checkout.", headers={"Retry-After": "1"}
                )
            if response.status != 200:
                raise aiohttp.ClientError()
            return await response.json()
    except (aiohttp.ClientError, TimeoutError):
        raise ProblemError(
            503, "INVENTORY_UNAVAILABLE", "Retry checkout.", headers={"Retry-After": "1"}
        ) from None


async def admit_checkout(request: Request, user: CurrentUser):
    async with request.app.state.limits.admit(request, user.sub):
        yield


@router.post("/api/checkout", status_code=201, dependencies=[Depends(admit_checkout)])
async def checkout(
    body: Checkout,
    user: CurrentUser,
    request: Request,
    response: Response,
    key: Annotated[str, Header(alias="Idempotency-Key", pattern=r"^[!-~]{1,255}$")],
) -> Order:
    state = request.app.state
    db: Database = state.db
    user_id = UUID(user.sub)
    reservation = body.reservation_id
    order_id = order_id_for(reservation)
    # Persist the binding before attach. No database lock spans a network request.
    async with db.acquire() as conn:
        claim = await conn.fetchrow(
            """WITH bound AS (
                 INSERT INTO checkout_keys VALUES ($1,$2,$3)
                 ON CONFLICT (user_id,key) DO UPDATE SET key=excluded.key
                 RETURNING reservation_id
               )
               SELECT bound.reservation_id AS binding, o.id, o.status, o.amount_paise,
                      o.reservation_id
               FROM bound LEFT JOIN orders o ON o.id=$4 AND o.user_id=$1""",
            user_id,
            key,
            reservation,
            order_id,
        )
        assert claim is not None
        if claim["binding"] != reservation:
            raise ProblemError(422, "IDEMPOTENCY_KEY_REUSED", "Key bound to another reservation.")
        if claim["id"]:
            response.headers["Idempotent-Replayed"] = "true"
            return Order.model_validate(dict(claim))

    correlation = current_correlation_id() or new_correlation_id()
    try:
        details = await attach(state, reservation, order_id, user_id, correlation)
    except ProblemError as exc:
        # A concurrent checkout may have confirmed the hold while attach was in flight.
        if exc.status != 409:
            raise
        async with db.acquire() as conn:
            existing = await conn.fetchrow(
                "SELECT * FROM orders WHERE id=$1 AND user_id=$2", order_id, user_id
            )
        if not existing:
            raise
        response.headers["Idempotent-Replayed"] = "true"
        return Order.model_validate(dict(existing))
    deadline = datetime.fromisoformat(details["expires_at"]) - timedelta(
        seconds=state.checkout.reservation_grace_s
    )
    created = make_envelope(
        OrderCreated(
            order_id=order_id,
            reservation_id=reservation,
            user_id=user_id,
            store_id=details["store_id"],
            product_id=details["product_id"],
            qty=details["qty"],
            amount_paise=details["amount_paise"],
            status="PENDING_PAYMENT",
        ),
        source="checkout",
        aggregate_version=1,
        correlation_id=correlation,
    )
    # After attach, allow extra queue time to avoid stranding a payment hold under load.
    async with db.acquire(wait_s=1.0) as conn:
        order = await conn.fetchrow(
            """WITH inserted AS (
                 INSERT INTO orders(id,reservation_id,user_id,store_id,product_id,qty,
                                    amount_paise,correlation_id,deadline)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING
                 RETURNING id,reservation_id,status,amount_paise
               ), published AS (
                 INSERT INTO outbox(topic,key,event_type,payload,headers)
                 SELECT $10,$11,$12,$13,$14 FROM inserted
               ) SELECT * FROM inserted""",
            order_id,
            reservation,
            user_id,
            details["store_id"],
            details["product_id"],
            details["qty"],
            details["amount_paise"],
            correlation,
            deadline,
            created.topic,
            created.partition_key,
            created.type,
            created.to_bytes(),
            created.kafka_headers(),
        )
        if not order:
            response.headers["Idempotent-Replayed"] = "true"
            order = await conn.fetchrow(
                "SELECT * FROM orders WHERE id=$1 AND user_id=$2", order_id, user_id
            )
            if not order:
                raise ProblemError(404, "NOT_FOUND", "Unknown order.")
        return Order.model_validate(dict(order))


@router.get("/api/orders/{id}")
async def get_order(id: UUID, user: CurrentUser, request: Request) -> Order:
    db: Database = request.app.state.db
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM orders WHERE id=$1 AND user_id=$2", id, UUID(user.sub)
        )
        if not row:
            raise ProblemError(404, "NOT_FOUND", "Unknown order.")
        return Order.model_validate(dict(row))


captures = TypeAdapter(Annotated[list[PaymentEvent], Field(min_length=1, max_length=64)])


@router.post("/api/payments/webhook", status_code=204)
async def webhook(request: Request, signature: Annotated[str, Header(alias="X-Signature")] = ""):
    raw = await request.body()
    verify(request.app.state.checkout, raw, signature)
    try:
        if raw.lstrip().startswith(b"["):
            await settle_captures(request.app.state.db, captures.validate_json(raw))
            return
        event = PaymentEvent.model_validate_json(raw)
    except ValidationError:
        raise ProblemError(422, "INVALID_PAYMENT", "Invalid payment event.") from None
    await payment_received(request.app.state.db, event)


app = create_app("checkout", [router], lifespan, title="Checkout")


def run() -> None:
    serve("checkout.api.main:app")
