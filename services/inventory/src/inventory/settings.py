from pydantic import Field

from common.auth import AuthSettings
from common.db import DatabaseSettings


class InventorySettings(DatabaseSettings):
    """Settings shared by the inventory API and worker."""

    reservation_ttl_s: int = Field(default=120, gt=0)
    reserve_batch_max_size: int = Field(default=256, ge=1)
    sold_out_flag_ttl_ms: int = Field(default=250, ge=0)
    reserve_call_timeout_ms: int = Field(default=2000, gt=0)


class InventoryApiSettings(InventorySettings, AuthSettings):
    """Settings of the inventory API process."""

    reserve_max_qty: int = Field(default=10, ge=1)
