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


def redact_request_values(value):
    """Scrub active and rejected correlation values from JSON log payloads."""
    if isinstance(value, str):
        correlation_id = get_correlation_id()
        if correlation_id:
            pattern = re.compile(
                rf"(?<![A-Za-z0-9._:-]){re.escape(correlation_id)}"
                rf"(?![A-Za-z0-9._:-])"
            )
            value = pattern.sub("[CORRELATION REDACTED]", value)
        for rejected in _REJECTED_HEADER_VALUES.get():
            if rejected:
                value = value.replace(rejected, "[HEADER REDACTED]")
        return value
    if isinstance(value, Mapping):
        return {
            key: redact_request_values(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_request_values(item) for item in value]
    return value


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
            except Exception:
                if response_started:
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
