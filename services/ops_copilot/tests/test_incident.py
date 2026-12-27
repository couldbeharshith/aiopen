import json
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import httpx

from ops_copilot.api import main


def test_incident_time():
    now = datetime(2026, 12, 24, 10, 10, tzinfo=main.IST)
    end = main.window_end("why did checkout errors spike at 20:03?", now)
    assert end == now.replace(hour=20, minute=4) - timedelta(days=1)
    assert main.window_end("now", now) == now


async def test_incident_access_and_fallback(monkeypatch):
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    question = main.Incident(question="Why did checkout spike?")

    async def evidence(end):
        return {"logs": {"sampled_errors": {"401": 12}}}

    monkeypatch.setattr(main, "investigate", evidence)
    result = await main.analyze(question)
    assert result["source"] == "telemetry"
    assert "401" in result["answer"]
    assert "unknown" in result["answer"]


async def test_checkout_log_codes_and_model_privacy(monkeypatch):
    def respond(request: httpx.Request) -> httpx.Response:
        values = [
            [
                "0",
                json.dumps(
                    {
                        "route": "/api/checkout",
                        "status": 429,
                        "code": code,
                        "correlation_id": "private-id",
                        "msg": "private-message",
                    }
                ),
            ]
            for code in ("OVERLOADED", "RATE_LIMITED", "OVERLOADED", "private-code")
        ]
        return httpx.Response(200, json={"data": {"result": [{"values": values}]}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        sample = await main.logs(http, datetime.now(main.IST))
    assert sample["sampled_errors"] == {"429": 4}
    assert sample["sampled_codes"] == {"OVERLOADED": 2, "RATE_LIMITED": 1}
    assert sample["correlation_ids"] == ["private-id"] * 3

    async def evidence(end):
        return {"logs": sample}

    monkeypatch.setattr(main, "investigate", evidence)
    monkeypatch.setenv("LLM_API_KEY", "mock")
    monkeypatch.setenv("LLM_BASE_URL", "https://mock.invalid")
    monkeypatch.setenv("LLM_MODEL", "mock")
    client = AsyncMock()
    complete = client.__aenter__.return_value.chat.completions.create
    complete.return_value.choices = []
    monkeypatch.setattr(main, "AsyncOpenAI", lambda **kw: client)
    result = await main.analyze(main.Incident(question="Why 429?"))
    complete.assert_awaited_once()
    prompt = complete.await_args.kwargs["messages"][-1]["content"]
    assert "private-" not in prompt
    assert json.loads(prompt)["data"]["logs"]["sampled_codes"] == sample["sampled_codes"]
    assert "2 sampled errors reported OVERLOADED" in result["answer"]

    complete.return_value.choices = [AsyncMock()]
    complete.return_value.choices[0].message.content = "There were 751 errors."
    guarded = await main.analyze(main.Incident(question="Why checkout errors?"))
    assert guarded["answer"] == result["answer"]

    complete.return_value.choices[0].message.content = "Inspect the admission queue."
    assisted = await main.analyze(main.Incident(question="Why checkout errors?"))
    assert assisted["answer"].startswith(result["answer"])
    assert assisted["answer"].endswith("Inspect the admission queue.")

    complete.side_effect = TimeoutError()
    fallback = await main.analyze(main.Incident(question="Why 429?"))
    assert fallback["source"] == "telemetry"
    assert "private-id" not in json.dumps(fallback)
    assert "correlation_ids" not in result["evidence"]["logs"]
