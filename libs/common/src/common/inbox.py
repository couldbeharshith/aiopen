from uuid import UUID

from common.db import Connection

INBOX_DDL = """
CREATE TABLE inbox (
  consumer text NOT NULL,
  event_id uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id));
"""

_CLAIM = "INSERT INTO inbox (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING"


class Inbox:
    """Consumer deduplication through the service's `inbox` table (shape in `INBOX_DDL`)."""

    @staticmethod
    async def claim(conn: Connection, consumer: str, event_id: UUID | str) -> bool:
        """Record `event_id` for `consumer`; False means it was already processed.

        Call inside the side-effect transaction so the claim commits or rolls back with it.
        """
        status: str = await conn.execute(_CLAIM, consumer, event_id)
        return status == "INSERT 0 1"
