import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import SecretStr

from common.webhooks import WebhookSettings, verify
from payment_mock.api.main import deliver_due


class CallbackSettings(WebhookSettings):
    checkout_webhook_url: str = "/api/payments/webhook"
    webhook_max_attempts: int = 8


def intent(status="CAPTURED"):
    return {
        "order_id": uuid4(),
        "event_id": uuid4(),
        "correlation_id": str(uuid4()),
        "amount_paise": 1700,
        "attempts": 1,
        "status": status,
    }


@pytest.mark.parametrize("response", [204, 409, 503, None])
async def test_callback_retries(response):
    settings = CallbackSettings(webhook_secret=SecretStr(str(uuid4())))
    captures = [intent(), intent()]
    decline = intent("DECLINED")
    sent = []

    @asynccontextmanager
    async def post(url, *, data, headers, allow_redirects):
        assert url == settings.checkout_webhook_url
        assert not allow_redirects
        verify(settings, data, headers["X-Signature"])
        payload = json.loads(data)
        sent.append(payload)
        if isinstance(payload, list):
            if response is None:
                raise TimeoutError
            yield SimpleNamespace(status=response)
        else:
            yield SimpleNamespace(status=204)

    completed = await deliver_due(SimpleNamespace(post=post), settings, [*captures, decline])
    assert [e["order_id"] for e in sent[0]] == [str(c["order_id"]) for c in captures]
    assert sent[-1]["type"] == "payment.failed"
    assert len(sent) == (4 if response == 409 else 2)
    expected = [*captures, decline] if response in (204, 409) else [decline]
    assert set(completed) == {row["order_id"] for row in expected}

    if response in (503, None):
        captures[0]["attempts"] = settings.webhook_max_attempts
        assert await deliver_due(SimpleNamespace(post=post), settings, captures) == [
            captures[0]["order_id"]
        ]
