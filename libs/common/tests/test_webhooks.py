import hashlib
import hmac
import time

import pytest
from pydantic import SecretStr

from common.problems import ProblemError
from common.webhooks import WebhookSettings, sign, verify


@pytest.mark.unit
def test_webhook_uses_exact_bytes_and_timestamp():
    secret = SecretStr("fixture")
    settings = WebhookSettings(webhook_secret=secret)
    now = int(time.time())
    body = b'{"a": 1}'
    digest = hmac.new(b"fixture", str(now).encode() + b"." + body, hashlib.sha256).hexdigest()
    signature = f"t={now},v1={digest}"
    assert sign(secret, body, now) == signature
    verify(settings, body, signature)
    with pytest.raises(ProblemError):
        verify(settings, b'{"a":1}', signature)
    for invalid in ("", "t=wrong", sign(secret, body, now - 301), sign(secret, body, now + 302)):
        with pytest.raises(ProblemError):
            verify(settings, body, invalid)
