"""Structured JSON logging with request/task context.

Every log line carries `timestamp`, `level`, `event`, `correlation_id`,
`tenant_id` and `lead_id`. The ids live in contextvars, so code only has to
bind them once (per HTTP request or per Celery task) and every logger call
below that point picks them up, including SQLAlchemy/Celery/uvicorn logs.
"""

import json
import logging
import sys
import time
import uuid
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

# Celery message header that carries the correlation id between processes.
# Not "correlation_id": AMQP/Celery already use that name for the task id.
CORRELATION_HEADER = "x_correlation_id"

correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant_id_var: ContextVar[str | None] = ContextVar("tenant_id", default=None)
lead_id_var: ContextVar[str | None] = ContextVar("lead_id", default=None)

_CONTEXT = {
    "correlation_id": correlation_id_var,
    "tenant_id": tenant_id_var,
    "lead_id": lead_id_var,
}

# Attributes every LogRecord has; anything else came from `extra=`.
_RECORD_ATTRS = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


def bind_log_context(**values: Any) -> None:
    """Attach ids to every log line emitted from this context onwards."""
    for key, value in values.items():
        _CONTEXT[key].set(str(value) if value is not None else None)


def clear_log_context() -> None:
    for var in _CONTEXT.values():
        var.set(None)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        message = record.getMessage()
        out: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(
                timespec="milliseconds"
            ),
            "level": record.levelname,
            "logger": record.name,
            "event": message,
            "message": message,
            **{key: var.get() for key, var in _CONTEXT.items()},
        }
        # `extra={...}` fields (including an explicit "event" name) win.
        for key, value in record.__dict__.items():
            if key not in _RECORD_ATTRS:
                out[key] = value
        if record.exc_info:
            out["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def configure_logging(level: str | int = "INFO") -> None:
    """Send every logger (ours, uvicorn, Celery) to one JSON stdout handler."""
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "celery"):
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
    # The request middleware logs one line per request with ids and timing.
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)


_request_logger = logging.getLogger("app.http")


class RequestContextMiddleware:
    """Pure ASGI middleware (not BaseHTTPMiddleware) so ids bound inside the
    endpoint (tenant_id, lead_id) are still visible when the request is logged."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers") or [])
        incoming = headers.get(b"x-correlation-id", b"").decode("latin-1").strip()
        correlation_id = incoming[:100] or str(uuid.uuid4())
        clear_log_context()
        bind_log_context(correlation_id=correlation_id)

        status = 500
        started = time.perf_counter()

        async def send_with_header(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message["headers"] = [
                    *message.get("headers", []),
                    (b"x-correlation-id", correlation_id.encode("latin-1")),
                ]
            await send(message)

        try:
            await self.app(scope, receive, send_with_header)
        finally:
            _request_logger.info(
                "%s %s -> %s", scope["method"], scope["path"], status,
                extra={
                    "event": "http.request",
                    "method": scope["method"],
                    "path": scope["path"],
                    "status": status,
                    "duration_ms": round((time.perf_counter() - started) * 1000, 1),
                },
            )
