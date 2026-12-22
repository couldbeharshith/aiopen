import threading
import time

from prometheus_client import Counter, Histogram, start_http_server
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from common.logging import get_logger

UNMATCHED_ROUTE = "<unmatched>"

_KNOWN_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"})
_LATENCY_BUCKETS = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.075,
    0.1,
    0.15,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)
_RED_LABELS = ("service", "route", "method", "status")

HTTP_REQUESTS = Counter(
    "http_requests_total",
    "HTTP requests by route template, method and status.",
    _RED_LABELS,
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration by route template, method and status.",
    _RED_LABELS,
    buckets=_LATENCY_BUCKETS,
)

_log = get_logger("metrics")
_server_lock = threading.Lock()
_server_port: int | None = None


def start_metrics_server(port: int, address: str = "0.0.0.0") -> None:
    """Serve this process's registry at :port/metrics once per process; port 0 disables it."""
    global _server_port
    if port == 0:
        return
    with _server_lock:
        if _server_port is not None:
            return
        start_http_server(port, addr=address)
        _server_port = port
    _log.info("metrics.server_started", port=port)


def route_template(scope: Scope, base_root_path: str = "") -> str:
    """Path template of the matched route, including any mount prefix; never the raw path."""
    route = scope.get("route")
    path = getattr(route, "path", None)
    if not isinstance(path, str):
        return UNMATCHED_ROUTE
    root_path = scope.get("root_path", "")
    if isinstance(root_path, str) and root_path.startswith(base_root_path):
        return root_path[len(base_root_path) :] + path
    return path


def _method_label(method: str) -> str:
    return method if method in _KNOWN_METHODS else "OTHER"


class MetricsMiddleware:
    """Pure ASGI middleware recording RED metrics per route template, method and status."""

    def __init__(self, app: ASGIApp, service: str) -> None:
        self.app = app
        self.service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        base_root_path: str = scope.get("root_path", "")
        status = 500

        async def send_with_status(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        started_at = time.perf_counter()
        try:
            await self.app(scope, receive, send_with_status)
        finally:
            elapsed_s = time.perf_counter() - started_at
            labels = (
                self.service,
                route_template(scope, base_root_path),
                _method_label(scope["method"]),
                str(status),
            )
            HTTP_REQUESTS.labels(*labels).inc()
            HTTP_REQUEST_DURATION.labels(*labels).observe(elapsed_s)
