import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from common.events import (
    CHECKOUT_ORDERS_TOPIC,
    EVENT_REGISTRY,
    INVENTORY_CATALOG_TOPIC,
    INVENTORY_COMMANDS_TOPIC,
    INVENTORY_EVENTS_TOPIC,
    ORDER_NAMESPACE,
    ConfirmReservation,
    EventData,
    InventoryEventData,
    OrderConfirmed,
    OrderCreated,
    OrderEventData,
    OrderExpired,
    OrderFailed,
    OrderRefunded,
    ProductUpserted,
    ReleaseReservation,
    ReservationConfirmed,
    ReservationConfirmFailed,
    ReservationCreated,
    ReservationExpired,
    ReservationReleased,
    Sale,
    SkuEventData,
    StockAdjusted,
    StockHeld,
    StockSnapshot,
    StockSold,
    StoreUpserted,
    decode_envelope,
    make_envelope,
    order_id_for,
)
from common.relay import delivery_headers

BIGINT_MAX = 2**63 - 1

ids = st.text(min_size=1, max_size=40)
texts = st.text(max_size=40)
uuids = st.uuids()
optional_uuids = st.none() | uuids
non_negative = st.integers(0, BIGINT_MAX)
positive = st.integers(1, BIGINT_MAX)
utc_offsets = st.integers(-14 * 60, 14 * 60).map(lambda m: timezone(timedelta(minutes=m)))
aware_datetimes = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2100, 1, 1),
    timezones=utc_offsets,
)


@st.composite
def stock_snapshots(draw: st.DrawFn) -> StockSnapshot:
    available, held, confirmed = (draw(st.integers(0, 2**61)) for _ in range(3))
    return StockSnapshot(
        total=available + held + confirmed,
        available=available,
        held=held,
        confirmed=confirmed,
        version=draw(non_negative),
        epoch=draw(non_negative),
    )


sku = {"store_id": ids, "product_id": ids}
inventory = {**sku, "stock": stock_snapshots()}
order = {
    "order_id": uuids,
    "user_id": uuids,
    "reservation_id": uuids,
    **sku,
    "qty": positive,
    "amount_paise": non_negative,
    "status": st.sampled_from(["PENDING_PAYMENT", "CONFIRMED", "FAILED", "EXPIRED", "REFUNDED"]),
    "reason": st.none() | texts,
}

PAYLOADS: dict[type[EventData], st.SearchStrategy[EventData]] = {
    ReservationCreated: st.builds(
        ReservationCreated,
        **inventory,
        reservation_id=uuids,
        user_id=uuids,
        qty=positive,
        expires_at=aware_datetimes,
    ),
    ReservationConfirmed: st.builds(
        ReservationConfirmed,
        **inventory,
        reservation_id=uuids,
        order_id=uuids,
        user_id=uuids,
        qty=positive,
        rereserved=st.booleans(),
    ),
    ReservationReleased: st.builds(
        ReservationReleased,
        **inventory,
        reservation_id=uuids,
        order_id=optional_uuids,
        user_id=uuids,
        qty=positive,
        reason=ids,
    ),
    ReservationExpired: st.builds(
        ReservationExpired,
        **inventory,
        reservation_id=uuids,
        order_id=optional_uuids,
        user_id=uuids,
        qty=positive,
    ),
    ReservationConfirmFailed: st.builds(
        ReservationConfirmFailed,
        **inventory,
        reservation_id=uuids,
        order_id=uuids,
        user_id=uuids,
        reason=ids,
    ),
    StockAdjusted: st.builds(
        StockAdjusted,
        **inventory,
        reason=st.sampled_from(["seed", "restock"]),
        is_flash=st.booleans(),
    ),
    StockHeld: st.builds(StockHeld, **inventory, units=positive, count=positive),
    StockSold: st.builds(
        StockSold,
        **inventory,
        sales=st.lists(
            st.builds(
                Sale,
                reservation_id=uuids,
                order_id=uuids,
                user_id=uuids,
                qty=positive,
                amount_paise=non_negative,
                correlation_id=ids,
                payment_event_id=uuids,
            ),
            min_size=1,
            max_size=4,
        ),
    ),
    StoreUpserted: st.builds(
        StoreUpserted,
        store_id=ids,
        name=texts,
        lat=st.floats(-90, 90, allow_nan=False, allow_infinity=False),
        lon=st.floats(-180, 180, allow_nan=False, allow_infinity=False),
    ),
    ProductUpserted: st.builds(
        ProductUpserted, product_id=ids, name=texts, price_paise=non_negative
    ),
    ConfirmReservation: st.builds(
        ConfirmReservation,
        **sku,
        reservation_id=uuids,
        order_id=uuids,
        allow_rereserve=st.booleans(),
    ),
    ReleaseReservation: st.builds(
        ReleaseReservation, **sku, reservation_id=uuids, order_id=uuids, reason=ids
    ),
    OrderCreated: st.builds(OrderCreated, **order),
    OrderConfirmed: st.builds(OrderConfirmed, **order),
    OrderFailed: st.builds(OrderFailed, **order),
    OrderExpired: st.builds(OrderExpired, **order),
    OrderRefunded: st.builds(OrderRefunded, **order),
}

registered_payloads = st.sampled_from(sorted(EVENT_REGISTRY)).flatmap(
    lambda event_type: PAYLOADS[EVENT_REGISTRY[event_type].model]
)


def expected_key_and_topic(data: EventData) -> tuple[str, str]:
    match data:
        case InventoryEventData():
            return f"{data.store_id}:{data.product_id}", INVENTORY_EVENTS_TOPIC
        case SkuEventData():
            return f"{data.store_id}:{data.product_id}", INVENTORY_COMMANDS_TOPIC
        case OrderEventData():
            return str(data.order_id), CHECKOUT_ORDERS_TOPIC
        case StoreUpserted():
            return f"store:{data.store_id}", INVENTORY_CATALOG_TOPIC
        case ProductUpserted():
            return f"product:{data.product_id}", INVENTORY_CATALOG_TOPIC
        case _:
            raise AssertionError(f"no expected key for {type(data).__name__}")


@pytest.mark.unit
def test_strategies_cover_every_registered_event() -> None:
    assert {spec.model for spec in EVENT_REGISTRY.values()} == set(PAYLOADS)


@pytest.mark.property
@given(
    data=registered_payloads,
    source=ids,
    correlation_id=ids,
    causation_id=st.none() | ids,
    time=aware_datetimes,
    aggregate_version=st.none() | non_negative,
)
def test_property_15_envelope_round_trip_and_keying(
    data: EventData,
    source: str,
    correlation_id: str,
    causation_id: str | None,
    time: datetime,
    aggregate_version: int | None,
) -> None:
    """**Validates: Requirements 12.7, 19.4**"""
    if aggregate_version is None and not isinstance(data, InventoryEventData):
        aggregate_version = 0
    envelope: Any = make_envelope(
        data,
        source=source,
        correlation_id=correlation_id,
        causation_id=causation_id,
        time=time,
        aggregate_version=aggregate_version,
    )
    expected_key, expected_topic = expected_key_and_topic(data)

    raw = envelope.to_bytes()
    headers = envelope.kafka_headers("trace")
    if isinstance(data, (StockHeld, StockSold)):
        assert headers["has_order"] == "0"
    assert delivery_headers(headers, raw) == headers
    if not isinstance(data, InventoryEventData):
        assert delivery_headers({"traceparent": "trace"}, raw) == headers
    decoded = decode_envelope(raw)

    assert decoded == envelope
    assert type(decoded.data) is type(data)
    assert decoded.to_bytes() == raw
    assert envelope.type == data.event_type
    assert envelope.partition_key == decoded.partition_key == expected_key
    assert envelope.topic == decoded.topic == expected_topic
    assert envelope.aggregate_id == expected_key
    if isinstance(data, InventoryEventData) and aggregate_version is None:
        assert envelope.aggregate_version == data.stock.version


def test_order_id_cutover():
    old = uuid.UUID("01a2b400-c8bf-7fff-bfff-ffffffffffff")
    assert order_id_for(old) == uuid.uuid5(ORDER_NAMESPACE, str(old))
    hold = uuid.UUID("01a2b400-c8c0-7abc-9abc-000000000012")
    assert str(order_id_for(hold)) == "01a2b400-c8c0-8abc-9abc-000000000012"
