from datetime import datetime
from http import HTTPStatus
from typing import Annotated
from uuid import UUID

from fastapi import Header, Request, Response
from fastapi.exceptions import RequestValidationError
from prometheus_client import Counter
from pydantic import BaseModel, ConfigDict, Field

from common.app import create_router
from common.auth import AccessClaims, CurrentUser
from common.problems import ProblemError
from inventory.api.fields import SkuPart, problem
from inventory.api.runtime import Runtime
from inventory.batcher import ReserveOutcome, ReserveResult

outcomes = Counter("reservation_outcomes", "Reservation decisions", ["outcome"])
IDEMPOTENCY_KEY_MAX_LENGTH = 255
REPLAYED_HEADER = "Idempotent-Replayed"

IdempotencyKey = Annotated[
    str | None,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=IDEMPOTENCY_KEY_MAX_LENGTH,
        pattern=r"^[!-~]+$",
        description="Optional. A repeat with the same key and body returns the original "
        "reservation; the same key with a different qty for the same store and product "
        "answers 422 IDEMPOTENCY_KEY_REUSED.",
    ),
]


class ReserveRequest(BaseModel):
    model_config = ConfigDict(frozen=True, coerce_numbers_to_str=True)

    store_id: SkuPart
    product_id: SkuPart
    qty: Annotated[int, Field(strict=True, ge=1, description="At most RESERVE_MAX_QTY.")]


class ReserveResponse(BaseModel):
    reservation_id: UUID
    store_id: str
    product_id: str
    qty: int
    expires_at: datetime


router = create_router(tags=["reservations"])


@router.post(
    "/api/cart/reserve",
    status_code=HTTPStatus.CREATED,
    summary="Hold stock of one product at one store",
    responses={
        401: problem("Missing, expired or invalid Access_Token"),
        404: problem("Unknown store or product (NOT_FOUND)"),
        409: problem("Not enough stock (SOLD_OUT) or per-user limit reached (PURCHASE_LIMIT)"),
        422: problem(
            "Invalid body or header (VALIDATION_FAILED), or an Idempotency-Key reused "
            "with a different qty (IDEMPOTENCY_KEY_REUSED)"
        ),
        429: problem("Overloaded (OVERLOADED), with Retry-After"),
        503: problem("Database unavailable (DATABASE_UNAVAILABLE), with Retry-After"),
    },
)
async def reserve(
    body: ReserveRequest,
    request: Request,
    user: CurrentUser,
    runtime: Runtime,
    response: Response,
    idempotency_key: IdempotencyKey = None,
) -> ReserveResponse:
    max_qty = runtime.settings.reserve_max_qty
    if body.qty > max_qty:
        raise RequestValidationError(
            [
                {
                    "loc": ("body", "qty"),
                    "msg": f"Input should be less than or equal to {max_qty}",
                    "type": "less_than_equal",
                }
            ]
        )
    async with runtime.admission.admit(request, user.sub):
        await runtime.admission.wait(body.store_id, body.product_id, user.sub)
        result = await runtime.batcher.reserve(
            body.store_id, body.product_id, _user_id(user), body.qty, idempotency_key
        )
    outcomes.labels(result.outcome.value).inc()
    return _granted_response(body, result, response)


def _user_id(user: AccessClaims) -> UUID:
    try:
        return UUID(user.sub)
    except ValueError:
        raise ProblemError(
            HTTPStatus.UNAUTHORIZED,
            "UNAUTHENTICATED",
            "Token subject is not a user id.",
            headers={"WWW-Authenticate": 'Bearer error="invalid_token"'},
        ) from None


def _granted_response(
    body: ReserveRequest, result: ReserveResult, response: Response
) -> ReserveResponse:
    match result.outcome:
        case ReserveOutcome.SOLD_OUT:
            raise ProblemError(
                HTTPStatus.CONFLICT, "SOLD_OUT", "Not enough stock left for this request."
            )
        case ReserveOutcome.LIMIT:
            raise ProblemError(
                HTTPStatus.CONFLICT,
                "PURCHASE_LIMIT",
                "This request would exceed the per-user purchase limit for this product.",
            )
        case ReserveOutcome.GRANTED | ReserveOutcome.REPLAY:
            pass
    if result.reservation_id is None or result.qty is None or result.expires_at is None:
        raise RuntimeError(f"reserve result {result.outcome} without reservation details")
    if result.qty != body.qty:
        raise ProblemError(
            HTTPStatus.UNPROCESSABLE_CONTENT,
            "IDEMPOTENCY_KEY_REUSED",
            "This Idempotency-Key was already used with a different qty for this store and "
            "product.",
        )
    if result.outcome is ReserveOutcome.REPLAY:
        response.headers[REPLAYED_HEADER] = "true"
    return ReserveResponse(
        reservation_id=result.reservation_id,
        store_id=body.store_id,
        product_id=body.product_id,
        qty=result.qty,
        expires_at=result.expires_at,
    )
