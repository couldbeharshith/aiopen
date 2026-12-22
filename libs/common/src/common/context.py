import re
import secrets
from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Self

import structlog
import uuid_utils

_TRACEPARENT = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$")
_CORRELATION_ID = re.compile(r"^[A-Za-z0-9._:\-]{1,128}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


@dataclass(frozen=True, slots=True)
class TraceContext:
    """W3C trace context of the current unit of work."""

    trace_id: str
    span_id: str
    flags: str = "00"

    @classmethod
    def new(cls) -> Self:
        return cls(trace_id=secrets.token_hex(16), span_id=secrets.token_hex(8))

    def child(self) -> Self:
        return replace(self, span_id=secrets.token_hex(8))

    @property
    def traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.flags}"


def parse_traceparent(value: str | None) -> TraceContext | None:
    if not value:
        return None
    match = _TRACEPARENT.match(value.strip())
    if match is None:
        return None
    version, trace_id, span_id, flags, rest = match.groups()
    if version == "ff" or (version == "00" and rest):
        return None
    if trace_id == _ZERO_TRACE_ID or span_id == _ZERO_SPAN_ID:
        return None
    return TraceContext(trace_id=trace_id, span_id=span_id, flags=flags)


def new_correlation_id() -> str:
    return str(uuid_utils.uuid7())


def accept_correlation_id(value: str | None) -> str | None:
    """Return an inbound correlation id if it is safe to log and forward, else None."""
    if value and _CORRELATION_ID.match(value):
        return value
    return None


correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)
trace_context_var: ContextVar[TraceContext | None] = ContextVar("trace_context", default=None)


def current_correlation_id() -> str | None:
    return correlation_id_var.get()


def current_trace_context() -> TraceContext | None:
    return trace_context_var.get()


@contextmanager
def bound_request_context(correlation_id: str, trace: TraceContext) -> Generator[None]:
    """Bind correlation and trace ids for logs and propagation until the block exits."""
    correlation_token = correlation_id_var.set(correlation_id)
    trace_token = trace_context_var.set(trace)
    try:
        with structlog.contextvars.bound_contextvars(
            correlation_id=correlation_id,
            trace_id=trace.trace_id,
            span_id=trace.span_id,
        ):
            yield
    finally:
        trace_context_var.reset(trace_token)
        correlation_id_var.reset(correlation_token)
