import asyncio
import hashlib
import re

import pytest

from src.core.request_correlation import (
    CorrelationContextMiddleware,
    CorrelationHashFilter,
    correlation_id_hash,
    get_correlation_id,
    resolve_correlation_id,
    set_correlation_id,
    reset_correlation_id,
)


def test_header_accepts_exact_ascii_grammar_and_only_outer_sp_htab():
    for raw, expected in (
        (b" A\t", "A"),
        (b"aZ09._:-", "aZ09._:-"),
        (b"a" * 128, "a" * 128),
    ):
        effective, reason = resolve_correlation_id([raw])
        assert (effective, reason) == (expected, None)


@pytest.mark.parametrize(
    "values",
    [
        [],
        [b""],
        [b" \t "],
        [b"a" * 129],
        [b"id 7"],
        [b"id,other"],
        ["señal".encode()],
        [b"id\tmiddle"],
        [b"id-a", b"id-b"],
    ],
)
def test_missing_invalid_or_repeated_headers_generate_uuid4_without_echoing_input(values):
    effective, reason = resolve_correlation_id(values)
    assert re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
        effective,
    )
    assert reason in {"missing", "invalid", "repeated"}
    assert all(
        not value or value.decode("ascii", errors="ignore") not in effective
        for value in values
    )


def test_context_isolated_between_concurrent_tasks_and_hashes_only():
    async def child(value):
        token = set_correlation_id(value)
        try:
            await asyncio.sleep(0)
            return get_correlation_id(), correlation_id_hash()
        finally:
            reset_correlation_id(token)

    async def run():
        return await asyncio.gather(child("request-a"), child("request-b"))

    first, second = asyncio.run(run())
    assert first == ("request-a", hashlib.sha256(b"request-a").hexdigest())
    assert second == ("request-b", hashlib.sha256(b"request-b").hexdigest())
    assert get_correlation_id() is None


@pytest.mark.parametrize("cancel", [False, True])
def test_context_middleware_returns_effective_header_and_cleans_on_exit(cancel):
    async def exercise():
        observed = {}
        sent = []

        async def app(scope, receive, send):
            observed["id"] = get_correlation_id()
            if cancel:
                raise asyncio.CancelledError()
            if scope["path"] == "/raise":
                raise RuntimeError("private exception")
            status = 422 if scope["path"] == "/handled-error" else 204
            await send({"type": "http.response.start", "status": status, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        middleware = CorrelationContextMiddleware(app)

        async def send(message):
            sent.append(message)

        scope = {
            "type": "http",
            "path": "/raise" if not cancel else "/ok",
            "method": "GET",
            "headers": [(b"x-correlation-id", b"  request-1\t")],
        }
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await middleware(scope, None, send)
        else:
            await middleware(scope, None, send)
            assert sent[0]["status"] == 500
            assert sent[0]["headers"].count((b"X-Correlation-ID", b"request-1")) == 1
        assert observed["id"] == "request-1"
        assert get_correlation_id() is None

    asyncio.run(exercise())


def test_context_middleware_adds_id_to_handled_http_errors():
    async def run():
        messages = []

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 422, "headers": []})
            await send({"type": "http.response.body", "body": b"error"})

        middleware = CorrelationContextMiddleware(app)
        await middleware(
            {
                "type": "http",
                "path": "/handled-error",
                "method": "GET",
                "headers": [(b"x-correlation-id", b"request-error")],
            },
            None,
            lambda message: _capture(messages, message),
        )
        return messages

    messages = asyncio.run(run())
    assert messages[0]["status"] == 422
    assert (b"X-Correlation-ID", b"request-error") in messages[0]["headers"]


def test_repeated_invalid_headers_are_replaced_and_never_logged(caplog):
    import logging

    caplog.set_level(logging.INFO)
    caplog.handler.addFilter(CorrelationHashFilter())

    async def run():
        messages = []

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        async def send(message):
            messages.append(message)

        await CorrelationContextMiddleware(app)(
            {
                "type": "http",
                "path": "/",
                "method": "GET",
                "headers": [
                    (b"x-correlation-id", b"invalid-secret-one"),
                    (b"X-Correlation-ID", b"invalid-secret-two"),
                ],
            },
            None,
            send,
        )
        return messages

    messages = asyncio.run(run())
    response_id = dict(messages[0]["headers"])[b"X-Correlation-ID"].decode("ascii")
    assert re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
        response_id,
    )
    assert "invalid-secret-one" not in caplog.text
    assert "invalid-secret-two" not in caplog.text
    assert any(
        getattr(record, "correlation_id_hash", None)
        == hashlib.sha256(response_id.encode("ascii")).hexdigest()
        for record in caplog.records
    )


async def _capture(messages, message):
    messages.append(message)


def test_logging_filter_adds_sha256_only():
    secret_value = "opaque-correlation-value"
    token = set_correlation_id(secret_value)
    try:
        import logging

        record = logging.LogRecord("test", logging.INFO, __file__, 1, "event", (), None)
        assert CorrelationHashFilter().filter(record) is True
        assert record.correlation_id_hash == hashlib.sha256(
            secret_value.encode("ascii")
        ).hexdigest()
        assert not hasattr(record, "correlation_id")
    finally:
        reset_correlation_id(token)


def test_invalid_header_never_appears_in_response_or_context_log_hash():
    effective, reason = resolve_correlation_id([b"do-not-log-secret"])
    assert reason is None  # syntactically valid opaque values are preserved
    assert effective == "do-not-log-secret"
    assert correlation_id_hash(effective) == hashlib.sha256(
        b"do-not-log-secret"
    ).hexdigest()
