import random
import time
from collections.abc import Callable

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from common.context import (
    TraceContext,
    accept_correlation_id,
    bound_request_context,
    new_correlation_id,
    parse_traceparent,
)
from common.logging import get_logger
from common.problems import internal_error_response

CORRELATION_HEADER = "x-correlation-id"
TRACEPARENT_HEADER = "traceparent"

_SAMPLED_STATUSES = frozenset({409, 429})
_access_log = get_logger("access")


def _header(scope: Scope, name: bytes) -> str | None:
    for key, value in scope["headers"]:
        if key == name:
            return value.decode("latin-1")
    return None


def is_sampled_status(status: int) -> bool:
    return 200 <= status < 300 or status in _SAMPLED_STATUSES


class CorrelationMiddleware:
    """Pure ASGI middleware: correlation and trace context, X-Correlation-ID, access logs.

    Unhandled exceptions are logged with their stack trace and answered with a 500 problem
    details body while the request context is still bound.
    """

    def __init__(
        self,
        app: ASGIApp,
        access_log_sample: float = 0.05,
        random_source: Callable[[], float] = random.random,
    ) -> None:
        self.app = app
        self.access_log_sample = access_log_sample
        self.random_source = random_source

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        correlation_id = (
            accept_correlation_id(_header(scope, CORRELATION_HEADER.encode()))
            or new_correlation_id()
        )
        parent = parse_traceparent(_header(scope, TRACEPARENT_HEADER.encode()))
        trace = parent.child() if parent else TraceContext.new()
        correlation_header = (CORRELATION_HEADER.encode(), correlation_id.encode())
        status = 500
        response_started = False

        async def send_with_correlation(message: Message) -> None:
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                status = message["status"]
                response_started = True
                message["headers"] = [*message.get("headers", ()), correlation_header]
            await send(message)

        started_at = time.perf_counter()
        with bound_request_context(correlation_id, trace):
            try:
                await self.app(scope, receive, send_with_correlation)
            except Exception:
                _access_log.exception("request.unhandled_exception", **_request_fields(scope))
                if response_started:
                    raise
                await internal_error_response()(scope, receive, send_with_correlation)
            finally:
                self._log_access(scope, status, time.perf_counter() - started_at)

    def _log_access(self, scope: Scope, status: int, elapsed_s: float) -> None:
        if is_sampled_status(status) and self.random_source() >= self.access_log_sample:
            return
        fields = {
            **_request_fields(scope),
            "status": status,
            "duration_ms": round(elapsed_s * 1000, 3),
        }
        if status >= 500:
            _access_log.error("http.request", **fields)
        elif status >= 400 and not is_sampled_status(status):
            _access_log.warning("http.request", **fields)
        else:
            _access_log.info("http.request", **fields)


def _request_fields(scope: Scope) -> dict[str, object]:
    route = scope.get("route")
    return {
        "method": scope["method"],
        "path": scope["path"],
        "route": getattr(route, "path", None),
    }
