import hashlib
import hmac
import re
import time
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, SecretStr

from common.problems import ProblemError
from common.settings import ServiceSettings


class WebhookSettings(ServiceSettings):
    webhook_secret: SecretStr = Field(min_length=1)
    webhook_tolerance_s: int = Field(default=300, gt=0)


class PaymentEvent(BaseModel):
    event_id: UUID
    order_id: UUID
    amount_paise: int = Field(ge=0)
    type: Literal["payment.succeeded", "payment.failed"]


def sign(secret: SecretStr, body: bytes, timestamp: int) -> str:
    message = str(timestamp).encode() + b"." + body
    digest = hmac.new(secret.get_secret_value().encode(), message, hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}"


def verify(settings: WebhookSettings, body: bytes, signature: str) -> None:
    match = re.fullmatch(r"t=([0-9]{1,12}),v1=[a-f0-9]{64}", signature)
    if match:
        timestamp = int(match[1])
        expected = sign(settings.webhook_secret, body, timestamp)
        if abs(time.time() - timestamp) <= settings.webhook_tolerance_s and hmac.compare_digest(
            expected, signature
        ):
            return
    raise ProblemError(401, "INVALID_SIGNATURE", "Invalid or expired webhook signature.")
