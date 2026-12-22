from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, cast

import orjson
from fastapi import APIRouter, FastAPI
from fastapi.datastructures import Default
from starlette.responses import JSONResponse

from common.correlation import CorrelationMiddleware
from common.health import Readiness, ReadinessCheck, health_router
from common.logging import configure_logging, get_logger
from common.metrics import MetricsMiddleware, start_metrics_server
from common.problems import install_problem_handlers
from common.settings import ServiceSettings

Lifespan = Callable[[FastAPI], AbstractAsyncContextManager[None]]

_log = get_logger("app")


class OrjsonResponse(JSONResponse):
    """JSON response rendered by orjson, for routes without a response model."""

    def render(self, content: Any) -> bytes:
        return orjson.dumps(content, option=orjson.OPT_NON_STR_KEYS)


ORJSON_DEFAULT = Default(OrjsonResponse)


def create_router(**kwargs: Any) -> APIRouter:
    """APIRouter whose untyped routes render with orjson.

    Routes with a return type or response model keep FastAPI's Pydantic JSON fast path,
    because the default stays a placeholder.
    """
    kwargs.setdefault("default_response_class", ORJSON_DEFAULT)
    return APIRouter(**kwargs)


def readiness(app: FastAPI) -> Readiness:
    """The app's readiness registry; lifespans add their dependency checks to it."""
    return cast(Readiness, app.state.readiness)


def create_app(
    service_name: str,
    routers: Sequence[APIRouter] = (),
    lifespan: Lifespan | None = None,
    *,
    settings: ServiceSettings | None = None,
    title: str | None = None,
    readiness_checks: Mapping[str, ReadinessCheck] | None = None,
) -> FastAPI:
    """Build a service's FastAPI app with logging, correlation, RED metrics, problem details,
    /healthz, /readyz and a /metrics server on METRICS_PORT started in the serving process.
    """
    settings = settings or ServiceSettings()
    configure_logging(service_name, settings.log_level)
    metrics_port = settings.metrics_port

    @asynccontextmanager
    async def app_lifespan(app: FastAPI) -> AsyncGenerator[None]:
        start_metrics_server(metrics_port)
        if lifespan is None:
            _log.info("service.started")
            yield
        else:
            async with lifespan(app):
                _log.info("service.started")
                yield
        _log.info("service.stopped")

    app = FastAPI(
        title=title or service_name,
        lifespan=app_lifespan,
        default_response_class=ORJSON_DEFAULT,
    )
    probes = Readiness(readiness_checks)
    app.state.readiness = probes

    install_problem_handlers(app)
    app.add_middleware(CorrelationMiddleware, access_log_sample=settings.access_log_sample)
    app.add_middleware(MetricsMiddleware, service=service_name)

    app.include_router(health_router(probes))
    for router in routers:
        app.include_router(router)
    return app
