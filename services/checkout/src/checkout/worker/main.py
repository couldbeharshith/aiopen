import asyncio
import sys

import httpx
from pydantic import Field

from checkout.saga import GROUP, inventory_subscription, transition
from common.auth import AuthSettings, load_service_token_signer
from common.db import Database
from common.logging import get_logger
from common.worker import WorkerSettings, run_worker

log = get_logger()


class Settings(WorkerSettings, AuthSettings):
    payment_mock_url: str
    payment_intent_timeout_ms: int = Field(default=300, gt=0)
    saga_runner_interval_ms: int = Field(default=200, gt=0)


async def claim_actions(db: Database):
    async with db.transaction() as conn:
        expired = await conn.fetch(
            """SELECT * FROM orders WHERE status='PENDING_PAYMENT' AND deadline<=now()
               ORDER BY deadline LIMIT 64 FOR UPDATE SKIP LOCKED"""
        )
        for order in expired:
            await transition(conn, order, "EXPIRED", "payment_timeout")
        return await conn.fetch(
            """UPDATE orders SET run_at=now()+interval '3 seconds'
               WHERE id IN (SELECT id FROM orders WHERE run_at<=now()
                 ORDER BY run_at LIMIT 64 FOR UPDATE SKIP LOCKED)
               RETURNING *"""
        )


async def send_action(client, db, signer, order):
    path = f"/internal/intents/{order['id']}"
    if order["action"] == "cancel":
        path += "/cancel"
    headers = signer.authorization_header("payment-mock")
    headers["X-Correlation-ID"] = order["correlation_id"]
    try:
        response = await client.post(
            path, headers=headers, json={"amount_paise": order["amount_paise"]}
        )
        response.raise_for_status()
    except httpx.HTTPError:
        log.warning(
            "payment.retry",
            order_id=str(order["id"]),
            action=order["action"],
            correlation_id=order["correlation_id"],
        )
        return
    async with db.transaction() as conn:
        if order["action"] == "cancel" and response.json()["status"] == "REFUNDED":
            await transition(conn, order, "REFUNDED", "capture_reversed")
        else:
            await conn.execute(
                """UPDATE orders SET action=NULL,run_at=NULL
                   WHERE id=$1 AND version=$2 AND action=$3""",
                order["id"],
                order["version"],
                order["action"],
            )


async def actions(db: Database, settings: Settings):
    signer = load_service_token_signer(settings, "checkout")
    async with httpx.AsyncClient(
        base_url=settings.payment_mock_url, timeout=settings.payment_intent_timeout_ms / 1000
    ) as client:
        while True:
            rows = await claim_actions(db)
            if rows:
                await asyncio.gather(*(send_action(client, db, signer, row) for row in rows))
            else:
                await asyncio.sleep(settings.saga_runner_interval_ms / 1000)


def run() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    sys.exit(
        asyncio.run(
            run_worker(
                "checkout",
                settings,
                GROUP,
                inventory_subscription,
                lambda db: actions(db, settings),
            )
        )
    )
