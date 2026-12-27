"""Bounded read-only incident analysis. No model-generated queries or raw logs."""

import asyncio
import json
import math
import os
import re
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import httpx
from fastapi import FastAPI, HTTPException
from openai import AsyncOpenAI, OpenAIError
from pydantic import BaseModel, Field

from common.app import create_app, create_router
from common.auth import AuthSettings, CurrentUser, install_auth, load_access_token_verifier
from common.server import serve

IST = timezone(timedelta(hours=5, minutes=30))
router = create_router()
busy = asyncio.Lock()
next_analysis = 0.0
CHECKOUT = 'http_requests_total{route="/api/checkout"}'
ROUTES = 'route=~"/api/cart/reserve|/api/checkout|/api/payments/webhook"'
ERROR_CODES = frozenset(
    {
        "UNAUTHENTICATED",
        "VALIDATION_FAILED",
        "IDEMPOTENCY_KEY_REUSED",
        "NOT_FOUND",
        "RESERVATION_NOT_ACTIVE",
        "RATE_LIMITED",
        "OVERLOADED",
        "ADMISSION_UNAVAILABLE",
        "DATABASE_UNAVAILABLE",
        "ORDER_UNAVAILABLE",
    }
)
QUERIES = {
    "http_status": f"sum by(status)(increase({CHECKOUT}[2m]))",
    "previous_http_status": f"sum by(status)(increase({CHECKOUT}[2m] offset 2m))",
    "admission": "sum by(service,reason)(increase(admission_rejections_total[2m]))",
    "orders": "sum by(status)(increase(order_transitions_total[2m]))",
    # Keep forwarded reservations separate from the Go ingress that sent them.
    "requests_per_second": (
        f"sum by(component,route,status)(rate(http_requests_total{{{ROUTES}}}[2m]))"
    ),
    "p95_seconds": (
        "histogram_quantile(0.95,sum by(le,component,route)"
        f"(rate(http_request_duration_seconds_bucket{{{ROUTES}}}[2m])))"
    ),
}


class Incident(BaseModel):
    question: str = Field(min_length=3, max_length=240)


def window_end(question: str, now: datetime) -> datetime:
    match = re.search(r"\b([01]?\d|2[0-3]):([0-5]\d)\b", question)
    if not match:
        return now
    minute = now.replace(hour=int(match[1]), minute=int(match[2]), second=0, microsecond=0)
    if minute > now:
        minute -= timedelta(days=1)
    return min(now, minute + timedelta(minutes=1))


async def metrics(http: httpx.AsyncClient, query: str, end: datetime) -> dict[str, float]:
    response = await http.get(
        "http://prometheus:9090/api/v1/query", params={"query": query, "time": end.timestamp()}
    )
    return {
        "/".join(row["metric"].values()): round(value, 4)
        for row in response.raise_for_status().json()["data"]["result"]
        if math.isfinite(value := float(row["value"][1]))
    }


async def logs(http: httpx.AsyncClient, end: datetime) -> dict:
    response = await http.get(
        "http://loki:3100/loki/api/v1/query_range",
        params={
            "query": (
                '{service="checkout"} |= "/api/checkout" | json | route="/api/checkout" '
                '| status >= 400 | __error__=""'
            ),
            "start": int(end.timestamp() - 120) * 10**9,
            "end": int(end.timestamp() * 10**9),
            "limit": 200,
        },
    )
    counts: Counter[str] = Counter()
    codes: Counter[str] = Counter()
    examples: list[str] = []
    for stream in response.raise_for_status().json()["data"]["result"]:
        for _, line in stream["values"]:
            item = json.loads(line)
            if item.get("route") == "/api/checkout":
                counts[str(int(item["status"]))] += 1
                code = item.get("code")
                if isinstance(code, str) and code in ERROR_CODES:
                    codes[code] += 1
                cid = item.get("correlation_id")
                if isinstance(cid, str) and len(examples) < 3:
                    examples.append(cid)
    return {
        "sampled_errors": dict(counts),
        "sampled_codes": dict(codes),
        "correlation_ids": examples,
    }


async def investigate(end: datetime) -> dict[str, object]:
    async with httpx.AsyncClient(timeout=4, trust_env=False) as http:
        results = await asyncio.gather(
            *(metrics(http, q, end) for q in QUERIES.values()),
            logs(http, end),
            return_exceptions=True,
        )
    return {
        key: "unavailable" if isinstance(value, Exception) else value
        for key, value in zip([*QUERIES, "logs"], results, strict=True)
    }


def telemetry_summary(evidence: dict, errors: dict[str, int], codes: dict[str, int]) -> str:
    def estimate(key):
        values = evidence.get(key)
        if not isinstance(values, dict) or not values:
            return "unknown"
        return str(round(sum(n for code, n in values.items() if code.startswith(("4", "5")))))

    summary = (
        f"Estimated checkout errors over two minutes {estimate('http_status')}, "
        f"previous two minutes {estimate('previous_http_status')}. "
    )
    if not errors:
        return summary + "No matching log samples. Check log ingestion before inferring a cause."
    code = max(errors, key=errors.__getitem__)
    if codes:
        reason = max(codes, key=codes.__getitem__)
        summary += f"{codes[reason]} sampled errors reported {reason}. "
    check = {
        "401": "Check bearer token expiry and issuer.",
        "409": "Check reservation expiry and release events.",
        "422": "Check the request body and idempotency key reuse.",
        "429": "Check rate limits and outstanding checkout requests.",
        "503": "Trace the request through inventory, Redis and database logs.",
    }.get(code, "Inspect the correlated checkout logs.")
    return (
        summary
        + f"HTTP {code} made up {errors[code]} of {sum(errors.values())} sampled errors. {check}"
    )


@router.post("/api/ops/ask")
async def ask(body: Incident, _user: CurrentUser) -> dict:
    global next_analysis
    now = asyncio.get_running_loop().time()
    if now < next_analysis:
        raise HTTPException(429, "Retry shortly", headers={"Retry-After": "5"})
    next_analysis = now + 5
    return await analyze(body)


async def analyze(body: Incident) -> dict:
    if busy.locked():
        raise HTTPException(429, "Analysis in progress", headers={"Retry-After": "5"})
    async with busy:
        end = window_end(body.question, datetime.now(IST))
        evidence = await investigate(end)
        sample = evidence.get("logs")
        errors = sample.get("sampled_errors", {}) if isinstance(sample, dict) else {}
        codes = sample.get("sampled_codes", {}) if isinstance(sample, dict) else {}
        if isinstance(sample, dict):
            evidence = {**evidence, "logs": {"sampled_errors": errors, "sampled_codes": codes}}
        report = {
            "end_ist": end.isoformat(),
            "window_seconds": 120,
            "evidence": evidence,
            "source": "telemetry",
            "answer": telemetry_summary(evidence, errors, codes),
        }
        key = os.getenv("LLM_API_KEY")
        if not key or (
            not errors
            and not any(
                isinstance(v, dict) and v
                for v in (evidence.get("http_status"), evidence.get("previous_http_status"))
            )
        ):
            return report
        timeout = float(os.getenv("LLM_TIMEOUT_S", "20"))
        try:
            async with (
                asyncio.timeout(timeout),
                AsyncOpenAI(
                    api_key=key,
                    base_url=os.environ["LLM_BASE_URL"],
                    timeout=timeout,
                    max_retries=0,
                ) as client,
            ):
                result = await client.chat.completions.create(
                    model=os.environ["LLM_MODEL"],
                    reasoning_effort="low",
                    messages=[
                        {
                            "role": "system",
                            "content": "Give one plausible explanation and a verification step "
                            "for checkout in under forty words. Use plain prose without digits "
                            "or quantities. The app supplies counts separately. http_status and "
                            "previous_http_status are already totals for adjacent two-minute "
                            "windows. Logs are sampled. Never assume a spike or invent evidence.",
                        },
                        {
                            "role": "user",
                            "content": json.dumps({"question": body.question, "data": evidence}),
                        },
                    ],
                )
                answer = result.choices[0].message.content if result.choices else None
                if answer and not any(char.isdigit() for char in answer):
                    report.update(source="model", answer=report["answer"] + "\n\n" + answer)
        except (OpenAIError, TimeoutError):
            pass
        return report


@asynccontextmanager
async def lifespan(app: FastAPI):
    install_auth(app, access_verifier=load_access_token_verifier(AuthSettings()))
    yield


app = create_app("ops-copilot", [router], lifespan, title="Incident copilot")


def run() -> None:
    serve("ops_copilot.api.main:app")
