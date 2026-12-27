from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, Request, Response
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from checkout.saga import payment_received, settle_captures
from common.app import create_app, create_router, readiness
from common.auth import (
    AuthSettings,
    CurrentUser,
    install_auth,
    load_access_token_verifier,
)
from common.context import current_correlation_id, new_correlation_id
from common.db import Database, DatabaseSettings
from common.events import order_id_for
from common.limits import Limits
from common.problems import ProblemError
from common.server import serve
from common.webhooks import PaymentEvent, WebhookSettings, verify


class Settings(DatabaseSettings, AuthSettings, WebhookSettings):
    payment_window_s: int = Field(default=600, gt=0)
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
    app.state.checkout = settings
    app.state.limits = Limits()
    db = await Database.open(settings, application_name="checkout-api", stateless=True)
    app.state.db = db
    readiness(app).add("postgres", db.ping)
    try:
        yield
    finally:
        await app.state.limits.redis.aclose()
        await db.close()


router = create_router()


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
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM checkout.place_order($1,$2,$3,$4,$5,$6,$7)",
            user_id,
            key,
            reservation,
            order_id,
            current_correlation_id() or new_correlation_id(),
            state.checkout.payment_window_s,
            state.checkout.reservation_grace_s,
        )
    assert row
    match row["outcome"]:
        case "KEY_REUSED":
            raise ProblemError(422, "IDEMPOTENCY_KEY_REUSED", "Key bound to another reservation.")
        case "NOT_FOUND":
            raise ProblemError(404, "NOT_FOUND", "Unknown reservation.")
        case "NOT_ACTIVE":
            raise ProblemError(409, "RESERVATION_NOT_ACTIVE", "Reservation no longer active.")
        case "REPLAY":
            response.headers["Idempotent-Replayed"] = "true"
        case "CREATED":
            pass
        case _:
            raise ProblemError(503, "ORDER_UNAVAILABLE", "Retry checkout.")
    return Order(
        id=order_id,
        reservation_id=reservation,
        status=row["order_status"],
        amount_paise=row["amount"],
    )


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
