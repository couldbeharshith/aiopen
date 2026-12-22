import asyncio
from collections.abc import Awaitable, Callable, Mapping
from http import HTTPStatus
from typing import Literal

from fastapi import APIRouter
from pydantic import BaseModel
from starlette.responses import Response

from common.logging import get_logger
from common.problems import problem_response

ReadinessCheck = Callable[[], Awaitable[bool | None]]
"""Async dependency probe: it passes unless it raises or returns False."""

CHECK_OK = "ok"
CHECK_FAILED = "failed"
CHECK_TIMEOUT = "timeout"

_log = get_logger("health")


class HealthStatus(BaseModel):
    status: Literal["ok"] = "ok"


class ReadinessStatus(BaseModel):
    status: Literal["ready"] = "ready"
    checks: dict[str, str]


class Readiness:
    """Named dependency checks behind /readyz; services add theirs in their lifespan."""

    def __init__(
        self,
        checks: Mapping[str, ReadinessCheck] | None = None,
        timeout_s: float = 1.0,
    ) -> None:
        self._checks: dict[str, ReadinessCheck] = dict(checks or {})
        self.timeout_s = timeout_s

    def add(self, name: str, check: ReadinessCheck) -> None:
        self._checks[name] = check

    def remove(self, name: str) -> None:
        self._checks.pop(name, None)

    async def run(self) -> dict[str, str]:
        names = list(self._checks)
        results = await asyncio.gather(*(self._run_one(name) for name in names))
        return dict(zip(names, results, strict=True))

    async def _run_one(self, name: str) -> str:
        try:
            async with asyncio.timeout(self.timeout_s):
                passed = await self._checks[name]()
        except TimeoutError:
            _log.warning("readiness.check_failed", check=name, error="timeout")
            return CHECK_TIMEOUT
        except Exception as exc:
            _log.warning("readiness.check_failed", check=name, error=type(exc).__name__)
            return CHECK_FAILED
        if passed is False:
            _log.warning("readiness.check_failed", check=name, error="returned false")
            return CHECK_FAILED
        return CHECK_OK


def health_router(readiness: Readiness) -> APIRouter:
    router = APIRouter(tags=["health"])

    @router.get("/healthz", summary="Liveness: the event loop is serving requests")
    async def healthz() -> HealthStatus:
        return HealthStatus()

    @router.get(
        "/readyz",
        summary="Readiness: every dependency check passes",
        response_model=ReadinessStatus,
        responses={503: {"description": "A dependency check failed (problem details)"}},
    )
    async def readyz() -> ReadinessStatus | Response:
        checks = await readiness.run()
        failed = sorted(name for name, result in checks.items() if result != CHECK_OK)
        if not failed:
            return ReadinessStatus(checks=checks)
        return problem_response(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "NOT_READY",
            f"Dependency checks failed: {', '.join(failed)}.",
            headers={"Retry-After": "2"},
            extensions={"checks": checks},
        )

    return router
