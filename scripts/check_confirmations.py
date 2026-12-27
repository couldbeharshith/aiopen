"""docker compose exec -T inventory-worker python - < scripts/check_confirmations.py"""

import asyncio
import json
import os
from uuid import uuid4

import asyncpg

from common.events import ReservationConfirmed, ReservationCreated, decode_envelope
from common.relay import delivery_headers
from inventory.worker.commands import _CONFIRM_GROUP, CONSUMER_GROUP


async def check(conn: asyncpg.Connection) -> None:
    store = f"check-{uuid4()}"
    qtys = [1, 3, 2, 4] * 24
    users, holds, orders, events = [[uuid4() for _ in qtys] for _ in range(4)]
    traces = ["trace", ""] * (len(qtys) // 2)
    args = holds, orders, [str(u) for u in users], events, traces, CONSUMER_GROUP
    await conn.execute("SELECT inventory.seed_sku($1,'sku',$2)", store, sum(qtys))
    await conn.execute(
        "SELECT * FROM inventory.reserve_batch($1,'sku','120s',$2,$3,$4,NULL,NULL,$5)",
        store,
        users,
        qtys,
        holds,
        [trace or None for trace in traces],
    )
    created = await conn.fetch(
        """SELECT payload::text AS body, headers::text AS headers FROM outbox
           WHERE key=$1 AND event_type='reservation.created' ORDER BY id""",
        store + ":sku",
    )
    for index, (row, hold) in enumerate(zip(created, holds, strict=True)):
        event = decode_envelope(row["body"])
        assert isinstance(event.data, ReservationCreated)
        assert event.data.reservation_id == hold
        assert event.data.qty == qtys[index]
        assert event.data.stock.available == 0
        headers = json.loads(row["headers"])
        assert delivery_headers(headers, row["body"].encode()) == event.kafka_headers(traces[index])
    await conn.execute(
        """UPDATE reservations r SET order_id=i.oid,status='PENDING_PAYMENT'
           FROM unnest($1::uuid[], $2::uuid[]) i(id,oid) WHERE r.id=i.id""",
        holds,
        orders,
    )
    key = store + ":sku"
    version = await conn.fetchval("SELECT version FROM inventory WHERE store_id=$1", store)
    assert await conn.execute(_CONFIRM_GROUP, *args) == f"INSERT 0 {len(qtys)}"
    assert await conn.execute(_CONFIRM_GROUP, *args) == "INSERT 0 0"
    rows = await conn.fetch(
        """SELECT payload::text AS body, headers::text AS headers FROM outbox
           WHERE key=$1 AND event_type='reservation.confirmed' ORDER BY id""",
        key,
    )
    confirmed = 0
    for index, (row, qty) in enumerate(zip(rows, qtys, strict=True)):
        event = decode_envelope(row["body"])
        item = event.data
        assert isinstance(item, ReservationConfirmed)
        assert (item.reservation_id, item.order_id, item.user_id, item.qty) == (
            holds[index],
            orders[index],
            users[index],
            qty,
        )
        confirmed += qty
        assert item.stock.confirmed == confirmed
        assert item.stock.held == sum(qtys) - confirmed
        assert item.stock.version == event.aggregate_version == version + index + 1
        assert event.causation_id == str(events[index])
        assert event.correlation_id == str(users[index])
        headers = json.loads(row["headers"])
        assert delivery_headers(headers, row["body"].encode()) == event.kafka_headers(traces[index])


async def main() -> None:
    conn = await asyncpg.connect(os.environ["DATABASE_URL"])
    tx = conn.transaction()
    await tx.start()
    try:
        await check(conn)
    finally:
        await tx.rollback()
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
