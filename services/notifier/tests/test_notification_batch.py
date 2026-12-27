from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from common.db import Database
from common.events import (
    OrderConfirmed,
    ReservationExpired,
    Sale,
    StockSnapshot,
    StockSold,
    make_envelope,
)
from common.kafka.consumer import ConsumedEvent
from notifier.api.main import record_notifications


def consumed(data, version, offset):
    envelope = make_envelope(data, source="test", aggregate_version=version, time=datetime.now(UTC))
    return ConsumedEvent(envelope, envelope.topic, 0, offset, None, envelope.kafka_headers())


@pytest.mark.unit
async def test_notification_batch_preserves_rows_and_duplicate_keys():
    user, order, reservation = uuid4(), uuid4(), uuid4()
    confirmed = consumed(
        OrderConfirmed(
            user_id=user,
            order_id=order,
            reservation_id=reservation,
            store_id="store",
            product_id="product",
            qty=2,
            amount_paise=400,
            status="CONFIRMED",
        ),
        2,
        0,
    )
    expired = consumed(
        ReservationExpired(
            user_id=uuid4(),
            reservation_id=uuid4(),
            store_id="other",
            product_id="product",
            qty=1,
            stock=StockSnapshot(total=3, available=3, held=0, confirmed=0, version=2, epoch=1),
        ),
        2,
        1,
    )
    events = [confirmed, expired, confirmed]
    pool = AsyncMock()
    db = Database(pool, acquire_timeout_s=0.15)
    conn = await pool.acquire()
    pool.acquire.reset_mock()

    await record_notifications(db, events)

    conn.execute.assert_awaited_once()
    query, *columns = conn.execute.await_args.args
    assert "WITH ORDINALITY" in query
    assert "ON CONFLICT(event_id) DO NOTHING" in query
    expected = [
        (e.id, e.data.user_id, e.type, e.data.reservation_id, e.data.order_id, e.time)
        for e in (event.envelope for event in events)
    ]
    assert columns == list(zip(*expected, strict=True))
    assert columns[4] == (order, None, order)
    pool.acquire.assert_awaited_once_with(timeout=0.15)


@pytest.mark.unit
async def test_grouped_sale_uses_order_as_notification_key_on_replay():
    sales = [
        Sale(
            reservation_id=uuid4(),
            order_id=uuid4(),
            user_id=uuid4(),
            qty=qty,
            amount_paise=200 * qty,
            correlation_id="checkout",
            payment_event_id=uuid4(),
        )
        for qty in (1, 2)
    ]
    sold = StockSold(
        store_id="store",
        product_id="product",
        stock=StockSnapshot(total=3, available=0, held=0, confirmed=3, version=5, epoch=1),
        sales=sales,
    )
    events = [consumed(sold, 5, offset) for offset in (0, 1)]
    pool = AsyncMock()
    db = Database(pool, acquire_timeout_s=0.15)
    conn = await pool.acquire()
    await record_notifications(db, events)
    query, *columns = conn.execute.await_args.args
    assert "ON CONFLICT(event_id) DO NOTHING" in query
    assert list(zip(*columns, strict=True)) == [
        (s.order_id, s.user_id, "order.confirmed", s.reservation_id, s.order_id, e.envelope.time)
        for e in events
        for s in sales
    ]


@pytest.mark.unit
async def test_notification_batch_does_not_swallow_write_failure():
    data = OrderConfirmed(
        user_id=uuid4(),
        order_id=uuid4(),
        reservation_id=uuid4(),
        store_id="store",
        product_id="product",
        qty=1,
        amount_paise=200,
        status="CONFIRMED",
    )
    pool = AsyncMock()
    db = Database(pool, acquire_timeout_s=0.15)
    conn = await pool.acquire()
    conn.execute.side_effect = RuntimeError("write failed")
    with pytest.raises(RuntimeError, match="write failed"):
        await record_notifications(db, [consumed(data, 2, 0)])
