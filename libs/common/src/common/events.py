"""Event envelope, event payload models and the registry of event types, topics and keys."""

import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Annotated, Any, ClassVar, Literal, Self, cast

import orjson
import uuid_utils.compat
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    model_validator,
)

from common.context import current_correlation_id, current_trace_context, new_correlation_id

INVENTORY_EVENTS_TOPIC = "inventory.events.v1"
INVENTORY_CATALOG_TOPIC = "inventory.catalog.v1"
INVENTORY_COMMANDS_TOPIC = "inventory.commands.v1"
CHECKOUT_ORDERS_TOPIC = "checkout.orders.v1"

DLQ_SUFFIX = ".dlq"
DLQ_PARTITIONS = 3
DLQ_RETENTION_DAYS = 30

ORDER_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "urn:blinkut:order")


@dataclass(frozen=True, slots=True)
class TopicSpec:
    name: str
    partitions: int
    retention_days: int
    compacted: bool = False


TOPICS: tuple[TopicSpec, ...] = (
    TopicSpec(INVENTORY_EVENTS_TOPIC, partitions=24, retention_days=30),
    TopicSpec(INVENTORY_CATALOG_TOPIC, partitions=6, retention_days=30, compacted=True),
    TopicSpec(INVENTORY_COMMANDS_TOPIC, partitions=24, retention_days=7),
    TopicSpec(CHECKOUT_ORDERS_TOPIC, partitions=12, retention_days=30),
)


def dlq_topic(topic: str) -> str:
    return f"{topic}{DLQ_SUFFIX}"


def new_event_id() -> uuid.UUID:
    return uuid_utils.compat.uuid7()


# Cutover by reservation time (2026-12-26 20:18 UTC), never by retry time.
_ORDERED_FROM = uuid.UUID("01a2b400-c8c0-7000-8000-000000000000")


def order_id_for(reservation_id: uuid.UUID) -> uuid.UUID:
    """Map UUIDv7 holds into UUIDv8 without losing time order or random bits."""
    if reservation_id.version == 7 and reservation_id >= _ORDERED_FROM:
        return uuid.UUID(int=reservation_id.int + (1 << 76))
    return uuid.uuid5(ORDER_NAMESPACE, str(reservation_id))


NonEmptyStr = Annotated[str, Field(min_length=1)]
OrderStatus = Literal["PENDING_PAYMENT", "CONFIRMED", "FAILED", "EXPIRED", "REFUNDED"]
StockAdjustReason = Literal["seed", "restock"]


class EventData(BaseModel):
    """Base class of every event payload; subclasses set `event_type`."""

    model_config = ConfigDict(frozen=True)

    event_type: ClassVar[str]


class StockSnapshot(BaseModel):
    model_config = ConfigDict(frozen=True)

    total: NonNegativeInt
    available: NonNegativeInt
    held: NonNegativeInt
    confirmed: NonNegativeInt
    version: NonNegativeInt
    epoch: NonNegativeInt

    @model_validator(mode="after")
    def _counters_add_up(self) -> Self:
        if self.available + self.held + self.confirmed != self.total:
            raise ValueError("available + held + confirmed must equal total")
        return self


class SkuEventData(EventData):
    store_id: NonEmptyStr
    product_id: NonEmptyStr


class InventoryEventData(SkuEventData):
    """Inventory events carry the SKU's full stock snapshot after the change."""

    stock: StockSnapshot


class ReservationCreated(InventoryEventData):
    event_type: ClassVar[str] = "reservation.created"

    reservation_id: uuid.UUID
    user_id: uuid.UUID
    qty: PositiveInt
    expires_at: AwareDatetime


class ReservationConfirmed(InventoryEventData):
    event_type: ClassVar[str] = "reservation.confirmed"

    reservation_id: uuid.UUID
    order_id: uuid.UUID
    user_id: uuid.UUID
    qty: PositiveInt
    rereserved: bool


class ReservationReleased(InventoryEventData):
    event_type: ClassVar[str] = "reservation.released"

    reservation_id: uuid.UUID
    order_id: uuid.UUID | None = None
    user_id: uuid.UUID
    qty: PositiveInt
    reason: NonEmptyStr


class ReservationExpired(InventoryEventData):
    event_type: ClassVar[str] = "reservation.expired"

    reservation_id: uuid.UUID
    order_id: uuid.UUID | None = None
    user_id: uuid.UUID
    qty: PositiveInt


class ReservationConfirmFailed(InventoryEventData):
    event_type: ClassVar[str] = "reservation.confirm_failed"

    reservation_id: uuid.UUID
    order_id: uuid.UUID
    user_id: uuid.UUID
    reason: NonEmptyStr


class StockAdjusted(InventoryEventData):
    event_type: ClassVar[str] = "stock.adjusted"

    reason: StockAdjustReason
    is_flash: bool


class StockHeld(InventoryEventData):
    """One final SKU snapshot for a group of successful reservations."""

    event_type: ClassVar[str] = "stock.held"

    units: PositiveInt
    count: PositiveInt


class Sale(BaseModel):
    model_config = ConfigDict(frozen=True)

    reservation_id: uuid.UUID
    order_id: uuid.UUID
    user_id: uuid.UUID
    qty: PositiveInt
    amount_paise: NonNegativeInt
    correlation_id: NonEmptyStr
    payment_event_id: uuid.UUID


class StockSold(InventoryEventData):
    """One final SKU snapshot with individually replayable confirmed sales."""

    event_type: ClassVar[str] = "stock.sold"

    sales: Annotated[list[Sale], Field(min_length=1)]


class StoreUpserted(EventData):
    event_type: ClassVar[str] = "store.upserted"

    store_id: NonEmptyStr
    name: str
    lat: Annotated[float, Field(ge=-90, le=90, allow_inf_nan=False)]
    lon: Annotated[float, Field(ge=-180, le=180, allow_inf_nan=False)]


class ProductUpserted(EventData):
    event_type: ClassVar[str] = "product.upserted"

    product_id: NonEmptyStr
    name: str
    price_paise: NonNegativeInt


class ConfirmReservation(SkuEventData):
    event_type: ClassVar[str] = "inventory.confirm_reservation"

    reservation_id: uuid.UUID
    order_id: uuid.UUID
    allow_rereserve: bool = False


class ReleaseReservation(SkuEventData):
    event_type: ClassVar[str] = "inventory.release_reservation"

    reservation_id: uuid.UUID
    order_id: uuid.UUID
    reason: NonEmptyStr


class OrderEventData(EventData):
    order_id: uuid.UUID
    user_id: uuid.UUID
    reservation_id: uuid.UUID
    store_id: NonEmptyStr
    product_id: NonEmptyStr
    qty: PositiveInt
    amount_paise: NonNegativeInt
    status: OrderStatus
    reason: str | None = None


class OrderCreated(OrderEventData):
    event_type: ClassVar[str] = "order.created"


class OrderConfirmed(OrderEventData):
    event_type: ClassVar[str] = "order.confirmed"


class OrderFailed(OrderEventData):
    event_type: ClassVar[str] = "order.failed"


class OrderExpired(OrderEventData):
    event_type: ClassVar[str] = "order.expired"


class OrderRefunded(OrderEventData):
    event_type: ClassVar[str] = "order.refunded"


class UnknownEventTypeError(ValueError):
    def __init__(self, event_type: object) -> None:
        super().__init__(f"unknown event type: {event_type!r}")
        self.event_type = event_type


class Envelope[T: EventData](BaseModel):
    """Common wrapper of every event on the backbone and in the outbox."""

    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    type: NonEmptyStr
    source: NonEmptyStr
    time: AwareDatetime
    correlation_id: NonEmptyStr
    causation_id: str | None = None
    aggregate_id: NonEmptyStr
    aggregate_version: NonNegativeInt
    schema_version: PositiveInt = 1
    data: T

    @model_validator(mode="after")
    def _type_matches_data(self) -> Self:
        expected = getattr(type(self.data), "event_type", None)
        if expected is not None and expected != self.type:
            raise ValueError(f"type {self.type!r} does not match data of type {expected!r}")
        return self

    @property
    def spec(self) -> "EventSpec[Any]":
        return spec_for_type(self.type)

    @property
    def topic(self) -> str:
        return self.spec.topic

    @property
    def partition_key(self) -> str:
        return self.spec.partition_key(self.data)

    def to_bytes(self) -> bytes:
        return orjson.dumps(self.model_dump(mode="json"))

    def kafka_headers(self, traceparent: str | None = None) -> dict[str, str]:
        """Kafka headers for this event; `traceparent` defaults to the current trace context."""
        headers = {
            "event_type": self.type,
            "event_id": str(self.id),
            "correlation_id": self.correlation_id,
            "schema_version": str(self.schema_version),
        }
        if traceparent is None and (trace := current_trace_context()) is not None:
            traceparent = trace.traceparent
        if traceparent:
            headers["traceparent"] = traceparent
        if isinstance(self.data, InventoryEventData):
            has_order = getattr(self.data, "order_id", None) is not None
            headers["has_order"] = "1" if has_order else "0"
        return headers


_ENVELOPE: Any = Envelope


@dataclass(frozen=True, slots=True)
class EventSpec[D: EventData]:
    model: type[D]
    topic: str
    partition_key: Callable[[D], str]
    schema_version: int = 1
    envelope_model: type[Envelope[D]] = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "envelope_model", _ENVELOPE[self.model])

    @property
    def type(self) -> str:
        return self.model.event_type


def sku_key(data: SkuEventData) -> str:
    return f"{data.store_id}:{data.product_id}"


def _store_key(data: StoreUpserted) -> str:
    return f"store:{data.store_id}"


def _product_key(data: ProductUpserted) -> str:
    return f"product:{data.product_id}"


def _order_key(data: OrderEventData) -> str:
    return str(data.order_id)


def _build_registry(*specs: EventSpec[Any]) -> Mapping[str, EventSpec[Any]]:
    registry: dict[str, EventSpec[Any]] = {}
    for spec in specs:
        if spec.type in registry:
            raise ValueError(f"duplicate event type {spec.type!r}")
        registry[spec.type] = spec
    return MappingProxyType(registry)


EVENT_REGISTRY: Mapping[str, EventSpec[Any]] = _build_registry(
    EventSpec(ReservationCreated, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(ReservationConfirmed, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(ReservationReleased, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(ReservationExpired, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(ReservationConfirmFailed, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(StockAdjusted, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(StockHeld, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(StockSold, INVENTORY_EVENTS_TOPIC, sku_key),
    EventSpec(StoreUpserted, INVENTORY_CATALOG_TOPIC, _store_key),
    EventSpec(ProductUpserted, INVENTORY_CATALOG_TOPIC, _product_key),
    EventSpec(ConfirmReservation, INVENTORY_COMMANDS_TOPIC, sku_key),
    EventSpec(ReleaseReservation, INVENTORY_COMMANDS_TOPIC, sku_key),
    EventSpec(OrderCreated, CHECKOUT_ORDERS_TOPIC, _order_key),
    EventSpec(OrderConfirmed, CHECKOUT_ORDERS_TOPIC, _order_key),
    EventSpec(OrderFailed, CHECKOUT_ORDERS_TOPIC, _order_key),
    EventSpec(OrderExpired, CHECKOUT_ORDERS_TOPIC, _order_key),
    EventSpec(OrderRefunded, CHECKOUT_ORDERS_TOPIC, _order_key),
)


def spec_for_type(event_type: object) -> EventSpec[Any]:
    spec = EVENT_REGISTRY.get(event_type) if isinstance(event_type, str) else None
    if spec is None:
        raise UnknownEventTypeError(event_type)
    return spec


def make_envelope[D: EventData](
    data: D,
    *,
    source: str,
    aggregate_version: int | None = None,
    aggregate_id: str | None = None,
    causation_id: str | None = None,
    correlation_id: str | None = None,
    time: datetime | None = None,
) -> Envelope[D]:
    """Wrap a payload, taking the correlation id from the current context when not given.

    The aggregate defaults to the event's partition key; inventory events default their
    `aggregate_version` to the snapshot version. Other events must pass it.
    """
    spec = spec_for_type(data.event_type)
    if aggregate_version is None:
        if not isinstance(data, InventoryEventData):
            raise ValueError(f"{spec.type} requires an explicit aggregate_version")
        aggregate_version = data.stock.version
    envelope = spec.envelope_model(
        id=new_event_id(),
        type=spec.type,
        source=source,
        time=time or datetime.now(UTC),
        correlation_id=correlation_id or current_correlation_id() or new_correlation_id(),
        causation_id=causation_id,
        aggregate_id=aggregate_id or spec.partition_key(data),
        aggregate_version=aggregate_version,
        schema_version=spec.schema_version,
        data=data,
    )
    return cast(Envelope[D], envelope)


def parse_envelope(payload: Mapping[str, Any]) -> Envelope[Any]:
    """Validate a decoded envelope against the model registered for its `type`."""
    return spec_for_type(payload.get("type")).envelope_model.model_validate(payload)


def decode_envelope(raw: bytes | bytearray | memoryview | str) -> Envelope[Any]:
    payload: object = orjson.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError("event payload must be a JSON object")
    return parse_envelope(cast(dict[str, Any], payload))
