"""Per-request correlation IDs for the MS3 HTTP boundary."""

from __future__ import annotations

from collections.abc import Mapping
from contextvars import ContextVar, Token
import hashlib
import logging
import re
import uuid


_CORRELATION_ID = ContextVar("ms3_correlation_id", default=None)
_REJECTED_HEADER_VALUES = ContextVar("ms3_rejected_correlation_headers", default=())
_VALID_CORRELATION_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}\Z", re.ASCII)
_logger = logging.getLogger(__name__)
_TRUSTED_LOG_FIELDS = frozenset(
    {
        "timestamp",
        "level",
        "service",
        "logger",
        "event",
        "correlation_id_hash",
        "correlation_reason",
        "correlation_source",
        "document_id",
        "processing_cycle_id",
        "worker_id",
        "maintenance_run_id",
        "operation_id",
        "http_method",
        "http_route",
        "http_status",
        "outcome",
        "duration_ms",
        "error_code",
        "principal_id",
        "operation",
        "reason",
    }
)


def is_valid_correlation_id(value: object) -> bool:
    """Return whether a value follows the approved opaque correlation grammar."""
    return isinstance(value, str) and _VALID_CORRELATION_ID.fullmatch(value) is not None


def get_correlation_id() -> str | None:
    return _CORRELATION_ID.get()


def set_correlation_id(value: str) -> Token:
    return _CORRELATION_ID.set(value)


def reset_correlation_id(token: Token) -> None:
    _CORRELATION_ID.reset(token)


def set_rejected_header_values(values: list[bytes] | tuple[bytes, ...]) -> Token:
    redaction_values = set()
    for value in values:
        if not value:
            continue
        redaction_values.add(value.decode("latin-1"))
        redaction_values.add(repr(value))
        try:
            decoded = value.decode("utf-8")
        except UnicodeDecodeError:
            continue
        if decoded:
            redaction_values.add(decoded)
            trimmed = decoded.strip(" \t")
            if trimmed:
                redaction_values.add(trimmed)
    return _REJECTED_HEADER_VALUES.set(tuple(sorted(redaction_values, key=len, reverse=True)))


def reset_rejected_header_values(token: Token) -> None:
    _REJECTED_HEADER_VALUES.reset(token)


def _redact_text(value: str, *, exact: bool = False) -> str:
    correlation_id = get_correlation_id()
    if correlation_id:
        if exact:
            value = value.replace(correlation_id, "[CORRELATION REDACTED]")
        else:
            pattern = re.compile(
                rf"(?<![A-Za-z0-9._:-]){re.escape(correlation_id)}"
                rf"(?![A-Za-z0-9._:-])"
            )
            value = pattern.sub("[CORRELATION REDACTED]", value)
    for rejected in _REJECTED_HEADER_VALUES.get():
        if not rejected:
            continue
        if exact:
            value = value.replace(rejected, "[HEADER REDACTED]")
        else:
            pattern = re.compile(
                rf"(?<![A-Za-z0-9._:-]){re.escape(rejected)}"
                rf"(?![A-Za-z0-9._:-])"
            )
            value = pattern.sub("[HEADER REDACTED]", value)
    return value


def redact_request_values(value, *, field_name: str | None = None, exact: bool = False):
    """Scrub active and rejected correlation values from JSON log payloads."""
    if field_name in _TRUSTED_LOG_FIELDS:
        return value
    exact = exact or field_name in {"exception", "stack"}
    if isinstance(value, str):
        return _redact_text(value, exact=exact)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _redact_text(bytes(value).decode("latin-1"), exact=exact)
    if isinstance(value, Mapping):
        return {
            key: redact_request_values(
                item,
                field_name=key if isinstance(key, str) else None,
                exact=exact,
            )
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_request_values(item, exact=exact) for item in value]
    return value


def sanitize_exception_for_outer_logging(error: BaseException) -> None:
    """Remove active correlation values from exception chains before rethrow."""
    pending = [error]
    seen: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        try:
            current.args = tuple(
                redact_request_values(argument, exact=True)
                for argument in current.args
            )
        except (AttributeError, TypeError):
            pass
        notes = getattr(current, "__notes__", None)
        if notes:
            current.__notes__ = [_redact_text(note, exact=True) for note in notes]
        pending.extend(
            chained
            for chained in (current.__cause__, current.__context__)
            if chained is not None
        )


def correlation_id_hash(value: str | None = None) -> str | None:
    effective = get_correlation_id() if value is None else value
    if effective is None:
        return None
    return hashlib.sha256(effective.encode("ascii")).hexdigest()


def resolve_correlation_id(values: list[bytes] | tuple[bytes, ...]) -> tuple[str, str | None]:
    """Return (effective ID, regeneration reason) for raw matching header values."""
    if not values:
        return str(uuid.uuid4()), "missing"
    if len(values) != 1:
        return str(uuid.uuid4()), "repeated"
    try:
        value = values[0].decode("ascii").strip(" \t")
    except UnicodeDecodeError:
        return str(uuid.uuid4()), "invalid"
    if not is_valid_correlation_id(value):
        return str(uuid.uuid4()), "invalid"
    return value, None


class CorrelationContextMiddleware:
    """ASGI middleware that scopes correlation context and response headers."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        matching_headers = [
            value
            for name, value in scope.get("headers", ())
            if name.lower() == b"x-correlation-id"
        ]
        correlation_id, reason = resolve_correlation_id(matching_headers)
        token = set_correlation_id(correlation_id)
        rejected_token = set_rejected_header_values(
            matching_headers if reason in {"invalid", "repeated"} else ()
        )
        response_started = False

        async def send_with_correlation(message):
            nonlocal response_started
            if message.get("type") == "http.response.start":
                headers = [
                    (name, value)
                    for name, value in message.get("headers", [])
                    if name.lower() != b"x-correlation-id"
                ]
                headers.append((b"X-Correlation-ID", correlation_id.encode("ascii")))
                message = {**message, "headers": headers}
                response_started = True
            await send(message)

        try:
            if reason is not None:
                _logger.info(
                    "Correlation identifier regenerated",
                    extra={
                        "correlation_id_hash": correlation_id_hash(correlation_id),
                        "correlation_reason": reason,
                    },
                )
            try:
                await self.app(scope, receive, send_with_correlation)
            except Exception as error:
                if response_started:
                    sanitize_exception_for_outer_logging(error)
                    raise
                _logger.exception(
                    "Unhandled MS3 request exception",
                    extra={"correlation_id_hash": correlation_id_hash(correlation_id)},
                )
                from starlette.responses import JSONResponse

                response = JSONResponse(
                    status_code=500,
                    content={"detail": "Internal Server Error"},
                )
                await response(scope, receive, send_with_correlation)
        finally:
            reset_rejected_header_values(rejected_token)
            reset_correlation_id(token)


class CorrelationHashFilter(logging.Filter):
    """Add only the SHA-256 fingerprint of the active request ID to log records."""

    def filter(self, record: logging.LogRecord) -> bool:
        value = correlation_id_hash()
        if value is not None:
            record.correlation_id_hash = value
        return True
