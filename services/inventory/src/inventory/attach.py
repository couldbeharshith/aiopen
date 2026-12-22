from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID

from common.db import Database, DatabaseUnavailable

ATTACH_CALL_TIMEOUT_S = 2.0

_ATTACH = """
SELECT outcome, reservation_id, store_id, product_id, user_id, qty, unit_price_paise,
       status::text AS status, order_id, expires_at
FROM inventory.attach_reservation($1, $2, $3, $4)
"""


class AttachOutcome(StrEnum):
    ATTACHED = "ATTACHED"
    ALREADY_ATTACHED = "ALREADY_ATTACHED"
    NOT_FOUND = "NOT_FOUND"
    NOT_ACTIVE = "NOT_ACTIVE"


@dataclass(frozen=True, slots=True)
class AttachedReservation:
    reservation_id: UUID
    order_id: UUID | None
    user_id: UUID
    store_id: str
    product_id: str
    qty: int
    unit_price_paise: int
    status: str
    expires_at: datetime

    @property
    def amount_paise(self) -> int:
        return self.qty * self.unit_price_paise


@dataclass(frozen=True, slots=True)
class AttachResult:
    outcome: AttachOutcome
    reservation: AttachedReservation | None


async def attach_reservation(
    db: Database, reservation_id: UUID, order_id: UUID, user_id: UUID, hold: timedelta
) -> AttachResult:
    """Run `inventory.attach_reservation`; details are None only for NOT_FOUND.

    Raises `DatabaseUnavailable` (503) on a lost connection or a call slower than
    `ATTACH_CALL_TIMEOUT_S`, `DatabaseOverloaded` (429) when no connection is free in time.
    """
    try:
        async with db.acquire() as conn:
            row = await conn.fetchrow(
                _ATTACH, reservation_id, order_id, user_id, hold, timeout=ATTACH_CALL_TIMEOUT_S
            )
    except TimeoutError:
        raise DatabaseUnavailable() from None
    if row is None:
        raise RuntimeError("attach_reservation returned no row")
    outcome = AttachOutcome(row["outcome"])
    if outcome is AttachOutcome.NOT_FOUND:
        return AttachResult(outcome, None)
    return AttachResult(
        outcome,
        AttachedReservation(
            reservation_id=row["reservation_id"],
            order_id=row["order_id"],
            user_id=row["user_id"],
            store_id=row["store_id"],
            product_id=row["product_id"],
            qty=row["qty"],
            unit_price_paise=row["unit_price_paise"],
            status=row["status"],
            expires_at=row["expires_at"],
        ),
    )
