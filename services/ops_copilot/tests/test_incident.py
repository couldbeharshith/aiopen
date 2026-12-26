from datetime import datetime, timedelta

import pytest
from fastapi import HTTPException

from ops_copilot.api import main


def test_incident_time():
    now = datetime(2026, 12, 24, 10, 10, tzinfo=main.IST)
    end = main.window_end("why did checkout errors spike at 20:03?", now)
    assert end == now.replace(hour=20, minute=4) - timedelta(days=1)
    assert main.window_end("now", now) == now


async def test_incident_access_and_fallback(monkeypatch):
    monkeypatch.setenv("OPS_API_KEY", "operator")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    question = main.Incident(question="Why did checkout spike?")
    with pytest.raises(HTTPException) as denial:
        await main.ask(question, "Bearer bad")
    assert denial.value.status_code == 401

    async def evidence(end):
        return {"logs": {"sampled_errors": {"401": 12}}}

    monkeypatch.setattr(main, "investigate", evidence)
    result = await main.ask(question, "Bearer operator")
    assert result["source"] == "telemetry"
    assert "401" in result["answer"]
    assert "unknown" in result["answer"]
