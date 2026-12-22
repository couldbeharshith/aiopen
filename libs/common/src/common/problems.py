from collections.abc import Mapping, Sequence
from http import HTTPStatus
from typing import Any, cast

import orjson
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import Response

from common.context import current_correlation_id

PROBLEM_MEDIA_TYPE = "application/problem+json"

_CODE_BY_STATUS = {
    HTTPStatus.UNAUTHORIZED: "UNAUTHENTICATED",
    HTTPStatus.UNPROCESSABLE_CONTENT: "VALIDATION_FAILED",
    HTTPStatus.INTERNAL_SERVER_ERROR: "INTERNAL",
}
_MAX_DETAILED_ERRORS = 5


class ProblemError(Exception):
    """Raise from application code to answer with an RFC 9457 problem details body."""

    def __init__(
        self,
        status: int,
        code: str,
        detail: str,
        *,
        title: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail
        self.title = title
        self.headers = headers


def problem_type(code: str) -> str:
    return f"urn:blinkut:problem:{code.lower().replace('_', '-')}"


def default_code(status: int) -> str:
    try:
        http_status = HTTPStatus(status)
    except ValueError:
        return f"HTTP_{status}"
    return _CODE_BY_STATUS.get(http_status, http_status.name)


def default_title(status: int) -> str:
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return "Error"


def problem_response(
    status: int,
    code: str,
    detail: str,
    *,
    title: str | None = None,
    headers: Mapping[str, str] | None = None,
    extensions: Mapping[str, Any] | None = None,
) -> Response:
    body: dict[str, Any] = {
        "type": problem_type(code),
        "title": title or default_title(status),
        "status": int(status),
        "detail": detail,
        "code": code,
        "correlation_id": current_correlation_id(),
    }
    if extensions:
        body.update(extensions)
    return Response(
        content=orjson.dumps(body),
        status_code=int(status),
        headers=dict(headers) if headers else None,
        media_type=PROBLEM_MEDIA_TYPE,
    )


def internal_error_response() -> Response:
    return problem_response(
        HTTPStatus.INTERNAL_SERVER_ERROR,
        "INTERNAL",
        "An unexpected error occurred. Quote the correlation_id when reporting it.",
    )


def _format_location(location: Any) -> str:
    if isinstance(location, list | tuple):
        return ".".join(map(str, cast(Sequence[object], location)))
    return str(location)


async def _handle_problem_error(_request: Request, exc: Exception) -> Response:
    if not isinstance(exc, ProblemError):
        raise exc
    return problem_response(exc.status, exc.code, exc.detail, title=exc.title, headers=exc.headers)


async def _handle_http_exception(_request: Request, exc: Exception) -> Response:
    if not isinstance(exc, StarletteHTTPException):
        raise exc
    raw_detail = cast(object, exc.detail)
    detail = raw_detail if isinstance(raw_detail, str) else default_title(exc.status_code)
    return problem_response(
        exc.status_code, default_code(exc.status_code), detail, headers=exc.headers
    )


async def _handle_validation_error(_request: Request, exc: Exception) -> Response:
    if not isinstance(exc, RequestValidationError):
        raise exc
    errors = [
        {
            "loc": _format_location(error.get("loc", ())),
            "msg": str(error.get("msg", "")),
            "type": str(error.get("type", "")),
        }
        for error in exc.errors()
    ]
    summary = "; ".join(
        f"{error['loc']}: {error['msg']}" for error in errors[:_MAX_DETAILED_ERRORS]
    )
    if len(errors) > _MAX_DETAILED_ERRORS:
        summary += f"; and {len(errors) - _MAX_DETAILED_ERRORS} more"
    return problem_response(
        HTTPStatus.UNPROCESSABLE_CONTENT,
        "VALIDATION_FAILED",
        summary or "Request validation failed.",
        extensions={"errors": errors},
    )


def install_problem_handlers(app: FastAPI) -> None:
    """Render ProblemError, HTTP errors and request validation errors as problem details.

    Unhandled exceptions become 500 INTERNAL in CorrelationMiddleware, which still has the
    request's correlation context when they surface.
    """
    app.add_exception_handler(ProblemError, _handle_problem_error)
    app.add_exception_handler(StarletteHTTPException, _handle_http_exception)
    app.add_exception_handler(RequestValidationError, _handle_validation_error)
