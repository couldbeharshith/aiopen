from collections.abc import Mapping
from typing import Protocol

from common.db import Connection

OUTBOX_DDL = """
CREATE TABLE outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic text NOT NULL,
  key text NOT NULL,
  event_type text NOT NULL,
  payload jsonb NOT NULL,
  headers jsonb NOT NULL DEFAULT '{}',
  created_at timestamptz NOT NULL DEFAULT now())
WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
"""

_INSERT = (
    "INSERT INTO outbox (topic, key, event_type, payload, headers) VALUES ($1, $2, $3, $4, $5)"
)


class OutboxEvent(Protocol):
    """What the writer needs from an event; `common.events.Envelope` satisfies it."""

    @property
    def type(self) -> str: ...

    @property
    def topic(self) -> str: ...

    @property
    def partition_key(self) -> str: ...

    def to_bytes(self) -> bytes: ...

    def kafka_headers(self, traceparent: str | None = None) -> dict[str, str]: ...


class OutboxWriter:
    """Writes events to the service's `outbox` table (shape in `OUTBOX_DDL`).

    The insert runs on the caller's connection, so it commits or rolls back with the caller's
    state change. The relay later publishes rows in `id` order with the stored headers.
    """

    @staticmethod
    async def add(
        conn: Connection, event: OutboxEvent, headers: Mapping[str, str] | None = None
    ) -> None:
        """Insert one event; `headers` are added to (and override) the event's Kafka headers.

        The event headers are `event_type`, `event_id`, `correlation_id`, `schema_version`,
        `traceparent` (from the current trace context) and `has_order` for inventory events.
        """
        row_headers = event.kafka_headers()
        if headers:
            row_headers.update(headers)
        await conn.execute(
            _INSERT, event.topic, event.partition_key, event.type, event.to_bytes(), row_headers
        )
