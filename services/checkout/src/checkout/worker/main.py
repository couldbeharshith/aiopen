import asyncio
import sys

import aiohttp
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
            """UPDATE orders SET run_at=now()+CASE WHEN action='create'
                 THEN interval '12 seconds' ELSE interval '3 seconds' END
               WHERE id IN (SELECT id FROM orders WHERE run_at<=now()
                 ORDER BY run_at LIMIT 64 FOR UPDATE SKIP LOCKED)
               RETURNING *"""
        )


async def create_batch(client, signer, orders):
    payload = [
        {
            "order_id": str(o["id"]),
            "amount_paise": o["amount_paise"],
            "correlation_id": o["correlation_id"],
        }
        for o in orders
    ]
    try:
        async with client.post(
            "/internal/intents",
            json=payload,
            headers=signer.authorization_header("payment-mock"),
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise aiohttp.ClientError()
            accepted = set(await response.json())
    except (aiohttp.ClientError, TimeoutError):
        log.warning("payment.batch_retry", size=len(orders))
        return []
    return [o for o in orders if str(o["id"]) in accepted]


async def send_action(client, db, signer, order):
    path = f"/internal/intents/{order['id']}"
    if order["action"] == "cancel":
        path += "/cancel"
    headers = signer.authorization_header("payment-mock")
    headers["X-Correlation-ID"] = order["correlation_id"]
    try:
        async with client.post(
            path,
            headers=headers,
            json={"amount_paise": order["amount_paise"]},
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise aiohttp.ClientError()
            result = await response.json()
    except (aiohttp.ClientError, TimeoutError):
        log.warning(
            "payment.retry",
            order_id=str(order["id"]),
            action=order["action"],
            correlation_id=order["correlation_id"],
        )
        return
    if order["action"] == "cancel" and result["status"] == "REFUNDED":
        async with db.transaction() as conn:
            await transition(conn, order, "REFUNDED", "capture_reversed")
        return None
    return order


async def acknowledge(db: Database, completed):
    if not completed:
        return
    # Webhooks can race this batch. Only clear actions whose versions still match.
    async with db.acquire() as conn:
        await conn.execute(
            """UPDATE orders o SET action=NULL,run_at=NULL
               FROM unnest($1::uuid[], $2::bigint[]) AS done(id,version)
               WHERE o.id=done.id AND o.version=done.version""",
            [row["id"] for row in completed],
            [row["version"] for row in completed],
        )


async def actions(db: Database, settings: Settings):
    signer = load_service_token_signer(settings, "checkout")
    async with aiohttp.ClientSession(
        base_url=settings.payment_mock_url,
        timeout=aiohttp.ClientTimeout(total=settings.payment_intent_timeout_ms / 1000),
    ) as client:
        while True:
            rows = await claim_actions(db)
            if rows:
                creates = [row for row in rows if row["action"] == "create"]
                if len(creates) > 1:
                    # A signed callback clears the lease during the status change. Only
                    # rejected intents need another write to schedule an earlier retry.
                    accepted = await create_batch(client, signer, creates)
                    if len(accepted) != len(creates):
                        sent_ids = {row["id"] for row in accepted}
                        retry = [row["id"] for row in creates if row["id"] not in sent_ids]
                        async with db.acquire() as conn:
                            await conn.execute(
                                """UPDATE orders SET run_at=now()+interval '3 seconds'
                                   WHERE id=ANY($1::uuid[]) AND action='create'""",
                                retry,
                            )
                    rows = [row for row in rows if row["action"] != "create"]
                if rows:
                    sent = await asyncio.gather(
                        *(send_action(client, db, signer, row) for row in rows)
                    )
                    await acknowledge(db, [row for row in sent if row is not None])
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
