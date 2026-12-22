from datetime import timedelta

from pydantic import Field, field_validator

from common.auth import AuthSettings
from common.db import DatabaseSettings
from common.settings import ServiceSettings


class InventorySettings(DatabaseSettings):
    """Settings shared by the inventory API and worker."""

    reservation_ttl_s: int = Field(default=120, gt=0)
    reserve_batch_max_size: int = Field(default=256, ge=1)
    sold_out_flag_ttl_ms: int = Field(default=250, ge=0)
    reserve_call_timeout_ms: int = Field(default=2000, gt=0)


class InventoryRouteSettings(ServiceSettings):
    """Read at import time to choose the mounted routers; needs no other configuration."""

    eval_enabled: bool = False

    @field_validator("eval_enabled", mode="before")
    @classmethod
    def _only_literal_true(cls, value: object) -> object:
        return value.strip().lower() == "true" if isinstance(value, str) else value


class InventoryApiSettings(InventorySettings, AuthSettings, InventoryRouteSettings):
    """Settings of the inventory API process."""

    reserve_max_qty: int = Field(default=10, ge=1)
    payment_window_s: int = Field(default=600, gt=0)
    reservation_grace_s: int = Field(default=60, ge=0)

    @property
    def attach_hold(self) -> timedelta:
        """Expiry of an attached reservation, counted from the attach call."""
        return timedelta(seconds=self.payment_window_s + self.reservation_grace_s)
