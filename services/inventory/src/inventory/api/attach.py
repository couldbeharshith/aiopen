from datetime import datetime
from http import HTTPStatus
from uuid import UUID

from fastapi import Depends, Response
from pydantic import BaseModel, ConfigDict

from common.app import create_router
from common.auth import require_service
from common.problems import ProblemError
from inventory.api.fields import problem
from inventory.api.reserve import REPLAYED_HEADER
from inventory.api.runtime import Runtime
from inventory.attach import AttachOutcome, attach_reservation


class AttachRequest(BaseModel):
    model_config = ConfigDict(frozen=True)

    order_id: UUID
    user_id: UUID


class AttachResponse(BaseModel):
    reservation_id: UUID
    order_id: UUID
    user_id: UUID
    store_id: str
    product_id: str
    qty: int
    unit_price_paise: int
    amount_paise: int
    status: str
    expires_at: datetime


router = create_router(tags=["internal"])


@router.post(
    "/internal/reservations/{reservation_id}/attach",
    summary="Attach a held reservation to an order (caller: checkout)",
    dependencies=[Depends(require_service("checkout"))],
    responses={
        401: problem("Missing or invalid Service_Token, or one for another audience or caller"),
        404: problem("Unknown reservation or another user's (NOT_FOUND)"),
        409: problem("Expired, released or attached to another order (RESERVATION_NOT_ACTIVE)"),
        422: problem("Invalid path or body (VALIDATION_FAILED)"),
        429: problem("Overloaded (OVERLOADED), with Retry-After"),
        503: problem("Database unavailable (DATABASE_UNAVAILABLE), with Retry-After"),
    },
)
async def attach(
    reservation_id: UUID, body: AttachRequest, runtime: Runtime, response: Response
) -> AttachResponse:
    result = await attach_reservation(
        runtime.db, reservation_id, body.order_id, body.user_id, runtime.settings.attach_hold
    )
    reservation = result.reservation
    if result.outcome is AttachOutcome.NOT_FOUND or reservation is None:
        raise ProblemError(HTTPStatus.NOT_FOUND, "NOT_FOUND", "Unknown reservation.")
    if result.outcome is AttachOutcome.NOT_ACTIVE:
        raise ProblemError(
            HTTPStatus.CONFLICT,
            "RESERVATION_NOT_ACTIVE",
            "Reservation has expired, was released or belongs to another order.",
        )
    if result.outcome is AttachOutcome.ALREADY_ATTACHED:
        response.headers[REPLAYED_HEADER] = "true"
    return AttachResponse(
        reservation_id=reservation.reservation_id,
        order_id=body.order_id,
        user_id=reservation.user_id,
        store_id=reservation.store_id,
        product_id=reservation.product_id,
        qty=reservation.qty,
        unit_price_paise=reservation.unit_price_paise,
        amount_paise=reservation.amount_paise,
        status=reservation.status,
        expires_at=reservation.expires_at,
    )
