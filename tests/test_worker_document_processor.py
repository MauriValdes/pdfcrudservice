"""RED tests for basic processing of one already-claimed document."""

import asyncio
import hashlib
import io
import json
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4
from uuid import NAMESPACE_URL, uuid5

import pytest
from bson import ObjectId
from gridfs.errors import CorruptGridFile, NoFile
from pymongo.errors import (
    AutoReconnect,
    ConnectionFailure,
    NetworkTimeout,
    OperationFailure,
    PyMongoError,
    ServerSelectionTimeoutError,
    WTimeoutError,
    WriteConcernError,
)

from src.core.exceptions import DatabaseUnavailableError
from src.core.logging_config import JsonFormatter
from src.core.request_correlation import get_correlation_id
from src.models.document import DocumentModel, DocumentStatus
from src.worker.exceptions import ProcessingLeaseLostError
from src.worker.circuit_breaker import (
    Admitted,
    CircuitBreaker,
    CircuitBreakerState,
)
from src.worker.error_classifier import classify_ms2_error
from src.worker.ms2_client import (
    MS2HTTPError,
    MS2InvalidResponseError,
    MS2TransportError,
    TransportKind,
)


def _document(**updates):
    values = {
        "_id": str(ObjectId()),
        "filename": "claimed.pdf",
        "checksum": "claimed-checksum",
        "size_bytes": 32,
        "status": DocumentStatus.PROCESSING.value,
        "created_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "file_id": ObjectId(),
        "worker_id": "worker-8-2",
        "fencing_token": str(uuid4()),
        "processing_cycle_id": str(uuid4()),
        "attempt_count": 0,
    }
    return DocumentModel.model_validate(values).model_copy(update=updates)


def _load_processor():
    # Import deferred so RED is caused by the not-yet-created processor module.
    from src.worker import document_processor

    return document_processor


def test_processing_correlation_is_original_or_deterministic_legacy_uuid5():
    from src.worker.document_processor import resolve_processing_correlation

    document_id = str(ObjectId())
    cycle_id = str(uuid4())
    derived = str(
        uuid5(NAMESPACE_URL, f"pdf-processing:{document_id}:{cycle_id}")
    )
    assert resolve_processing_correlation(
        document_id, cycle_id, "reception-original"
    ) == ("reception-original", "reception")
    assert resolve_processing_correlation(
        document_id,
        cycle_id,
        "reception-original",
        "already-resolved-processing-id",
    ) == ("already-resolved-processing-id", "manual_retry")
    transient = _document(
        correlation_id="reception-original",
        processing_correlation_id="transient-processing-id",
    )
    assert transient.processing_correlation_id == "transient-processing-id"
    assert transient.model_dump()["processing_correlation_id"] == (
        "transient-processing-id"
    )
    assert resolve_processing_correlation(document_id, cycle_id, None) == (
        derived,
        "legacy_processing",
    )
    assert transient.processing_correlation_id == "transient-processing-id"


@pytest.mark.parametrize(
    ("reception_id", "cycle_id"),
    [
        ("original-reception", "administrative-cycle-correlation"),
        ("same-opaque-id", "same-opaque-id"),
    ],
)
def test_manual_retry_processing_source_comes_from_durable_cycle_field_presence(
    reception_id, cycle_id
):
    from src.worker.document_processor import resolve_processing_correlation

    assert resolve_processing_correlation(
        str(ObjectId()),
        str(uuid4()),
        reception_id,
        cycle_id,
    ) == (cycle_id, "manual_retry")


@pytest.mark.asyncio
async def test_manual_retry_worker_event_uses_effective_hash_and_source(
    monkeypatch, caplog
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    original_id = "original-reception"
    administrative_id = "admin-retry-correlation"
    document = _document(
        correlation_id=original_id,
        processing_correlation_id=administrative_id,
    )
    repository, gridfs, ms2 = _dependencies()
    observed = []

    async def extract(*_args, **_kwargs):
        observed.append(get_correlation_id())
        return SimpleNamespace(content="text", page_count=1)

    ms2.extract.side_effect = extract
    caplog.set_level(logging.INFO)
    await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    started = next(
        record
        for record in caplog.records
        if getattr(record, "event", None) == "document.processing.started"
    )
    assert observed == [administrative_id]
    assert document.correlation_id == original_id
    assert document.processing_correlation_id == administrative_id
    assert started.correlation_source == "manual_retry"
    assert started.correlation_id_hash == hashlib.sha256(
        administrative_id.encode()
    ).hexdigest()
    rendered = JsonFormatter("pdf-worker").format(started)
    assert administrative_id not in rendered
    assert original_id not in rendered


@pytest.mark.parametrize(
    ("document_id", "cycle_id", "correlation_id", "processing_correlation_id"),
    [
        ("not-an-object-id", str(uuid4()), None, None),
        (str(ObjectId()).upper(), str(uuid4()), None, None),
        (str(ObjectId()), "not-a-uuid", None, None),
        (str(ObjectId()), str(uuid4()).upper(), None, None),
        (str(ObjectId()), str(uuid4()), "contains space", None),
        (str(ObjectId()), str(uuid4()), None, "contains\t tab"),
        (str(ObjectId()), str(uuid4()), "é", None),
    ],
)
def test_invalid_durable_correlation_or_noncanonical_ids_are_rejected(
    document_id, cycle_id, correlation_id, processing_correlation_id
):
    from src.worker.document_processor import resolve_processing_correlation

    with pytest.raises(ValueError):
        resolve_processing_correlation(
            document_id,
            cycle_id,
            correlation_id,
            processing_correlation_id,
        )


@pytest.mark.asyncio
async def test_processor_sets_and_cleans_per_document_correlation(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(correlation_id="durable-reception")
    repository, gridfs, ms2 = _dependencies()
    seen = []

    async def extract(*args, **kwargs):
        seen.append(get_correlation_id())
        return SimpleNamespace(content="text", page_count=1)

    ms2.extract.side_effect = extract
    assert get_correlation_id() is None
    await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )
    assert seen == ["durable-reception"]
    assert get_correlation_id() is None


@pytest.mark.asyncio
async def test_concurrent_documents_keep_context_isolated_and_emit_safe_cycle_events(
    monkeypatch, caplog
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    caplog.set_level(logging.INFO)
    docs = [
        _document(
            correlation_id=f"durable-{index}",
            processing_cycle_id=str(uuid4()),
            worker_id=f"worker-{index}",
        )
        for index in range(2)
    ]
    dependencies = [_dependencies(), _dependencies()]
    observed = []

    async def extract_for(index):
        async def extract(*_args, **_kwargs):
            await asyncio.sleep(0)
            observed.append((index, get_correlation_id()))
            return SimpleNamespace(content="text", page_count=1)

        dependencies[index][2].extract.side_effect = extract

    await asyncio.gather(extract_for(0), extract_for(1))
    await asyncio.gather(
        *(
            _process(
                processor,
                doc,
                processing_repository=deps[0],
                gridfs_repository=deps[1],
                ms2_client=deps[2],
            )
            for doc, deps in zip(docs, dependencies)
        )
    )
    assert sorted(observed) == [(0, "durable-0"), (1, "durable-1")]
    assert get_correlation_id() is None
    started = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "document.processing.started"
    ]
    assert len(started) == 2
    for record, doc in zip(
        sorted(started, key=lambda item: item.document_id),
        sorted(docs, key=lambda item: item.id),
    ):
        assert record.correlation_id_hash == hashlib.sha256(
            doc.correlation_id.encode()
        ).hexdigest()
        assert record.correlation_source == "reception"
        assert record.processing_cycle_id == doc.processing_cycle_id
        assert record.worker_id == doc.worker_id
        assert doc.correlation_id not in record.getMessage()
        json_record = JsonFormatter("pdf-worker").format(record)
        payload = json.loads(json_record)
        assert payload["event"] == "document.processing.started"
        assert payload["correlation_id_hash"] == hashlib.sha256(
            doc.correlation_id.encode()
        ).hexdigest()
        assert doc.correlation_id not in json_record


@pytest.mark.asyncio
async def test_legacy_uuid5_remains_stable_across_worker_reclaim_and_retry_cycle():
    from src.worker.document_processor import resolve_processing_correlation

    document_id = str(ObjectId())
    stable_cycle = str(uuid4())
    first_claim = _document(
        _id=document_id,
        processing_cycle_id=stable_cycle,
        worker_id="worker-before-restart",
    )
    recovered_claim = first_claim.model_copy(
        update={"worker_id": "worker-after-restart", "fencing_token": str(uuid4())}
    )
    first = resolve_processing_correlation(
        first_claim.id, first_claim.processing_cycle_id, first_claim.correlation_id
    )
    recovered = resolve_processing_correlation(
        recovered_claim.id,
        recovered_claim.processing_cycle_id,
        recovered_claim.correlation_id,
    )
    next_cycle = resolve_processing_correlation(
        document_id, str(uuid4()), None
    )
    assert first == recovered
    assert first[0] != next_cycle[0]
    assert first[1] == next_cycle[1] == "legacy_processing"


@pytest.mark.asyncio
async def test_processor_exception_cleans_correlation_context(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(correlation_id="durable-before-error")
    repository, gridfs, ms2 = _dependencies()
    ms2.extract.side_effect = RuntimeError("safe error")

    with pytest.raises(RuntimeError, match="safe error"):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    assert get_correlation_id() is None


@pytest.mark.asyncio
async def test_worker_exception_is_safe_for_logging_after_context_cleanup(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    correlation_id = "worker-private-correlation"
    document = _document(correlation_id=correlation_id)
    repository, gridfs, ms2 = _dependencies()
    ms2.extract.side_effect = RuntimeError(
        f"safe worker diagnostic correlation={correlation_id}"
    )

    with pytest.raises(RuntimeError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    assert get_correlation_id() is None

    # Model the worker's outer error reporter, which runs after the processor
    # has reset its ContextVar and may log the re-raised exception traceback.
    stream = io.StringIO()
    logger = logging.getLogger("src.worker.outer_error_probe")
    previous_level, previous_propagate = logger.level, logger.propagate
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter("pdf-worker"))
    logger.setLevel(logging.ERROR)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        error = raised.value
        logger.error(
            "worker task failed",
            exc_info=(type(error), error, error.__traceback__),
        )
        output = stream.getvalue()
    finally:
        logger.removeHandler(handler)
        handler.close()
        logger.setLevel(previous_level)
        logger.propagate = previous_propagate
    assert correlation_id not in output


@pytest.mark.asyncio
async def test_processor_cancellation_cleans_correlation_context(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(correlation_id="durable-before-cancel")
    repository, gridfs, ms2 = _dependencies()
    ms2.extract.side_effect = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    assert get_correlation_id() is None



def _process(processor, document, **dependencies):
    """Call through the strict processor contract with explicit breaker inputs."""
    if "circuit_breaker" not in dependencies:
        dependencies["circuit_breaker"] = CircuitBreaker()
    if "circuit_breaker_busy_retry_seconds" not in dependencies:
        dependencies["circuit_breaker_busy_retry_seconds"] = 1.0
    return processor.process_claimed_document(document, **dependencies)


class _RecordingCircuitBreaker(CircuitBreaker):
    def __init__(self, events, *, monotonic_clock=lambda: 0.0):
        self.events = events
        super().__init__(monotonic_clock=monotonic_clock)

    def admit(self):
        self.events.append(("admit",))
        return super().admit()

    def record_success(self, permit):
        self.events.append(("record_success",))
        return super().record_success(permit)

    def record_error(self, permit, category):
        self.events.append(("record_error", category.code))
        return super().record_error(permit, category)

    def release(self, permit):
        self.events.append(("release",))
        return super().release(permit)


class _FakeMonotonicClock:
    def __init__(self, value=0.0):
        self.value = value

    def __call__(self):
        return self.value


def _classified_error(error):
    category = classify_ms2_error(error)
    assert category is not None
    return category


def _open_breaker(clock):
    breaker = CircuitBreaker(monotonic_clock=clock)
    category = _classified_error(MS2HTTPError(503, "transient", None))
    for _ in range(5):
        admission = breaker.admit()
        assert isinstance(admission, Admitted)
        assert breaker.record_error(admission.permit, category)
    assert breaker.state is CircuitBreakerState.OPEN
    return breaker


@pytest.mark.asyncio
async def test_processor_requires_explicit_breaker_dependencies(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()

    with pytest.raises(TypeError):
        await processor.process_claimed_document(
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )


def _dependencies(*, pdf_bytes=b"%PDF-test", extraction=None):
    repository = SimpleNamespace(
        renew_processing_lease=AsyncMock(return_value=True),
        record_ms2_attempt=AsyncMock(return_value=1),
        complete_processing=AsyncMock(return_value=True),
        fail_processing=AsyncMock(),
        fail_missing_original=AsyncMock(return_value=True),
        fail_exhausted_processing=AsyncMock(),
        schedule_transient_retry=AsyncMock(),
        release_for_circuit_open=AsyncMock(return_value=True),
        observe_transition_state=AsyncMock(return_value=None),
    )
    gridfs = SimpleNamespace(read=AsyncMock(return_value=pdf_bytes))
    ms2 = SimpleNamespace(
        extract=AsyncMock(
            return_value=extraction
            or SimpleNamespace(content="extracted text", page_count=2)
        )
    )
    return repository, gridfs, ms2


def _ambiguous_database_error(message="write acknowledgement unavailable"):
    error = DatabaseUnavailableError(message)
    error.__cause__ = NetworkTimeout("simulated transport timeout")
    return error


def _assert_resolution_log(caplog, resolution, transition, document, error):
    records = [
        record
        for record in caplog.records
        if hasattr(record, "transition_resolution")
    ]
    assert len(records) == 1
    record = records[0]
    assert record.transition_resolution == resolution
    assert record.transition_operation == transition
    assert record.document_id == document.id
    assert record.exception_type == type(error).__name__
    assert str(error) not in caplog.text
    assert "extracted text" not in caplog.text


def _run_inline(monkeypatch, processor_module):
    async def inline_heartbeat(
        document,
        *,
        processing_repository,
        operation,
    ):
        return await operation()

    monkeypatch.setattr(
        processor_module,
        "run_with_heartbeat",
        inline_heartbeat,
    )
    monkeypatch.setattr(
        processor_module,
        "read_claimed_pdf",
        AsyncMock(return_value=b"%PDF-test"),
    )


def _run_with_fast_heartbeat(
    monkeypatch,
    processor_module,
    *,
    operation_gate=None,
    transition_waiting=None,
):
    from src.worker.heartbeat import run_with_heartbeat

    async def fast_heartbeat(
        document,
        *,
        processing_repository,
        operation,
    ):
        coordinator = getattr(operation, "_transition_coordinator", None)
        if transition_waiting is not None and coordinator is not None:
            original_finish_transition = coordinator.finish_transition

            async def observed_finish_transition():
                transition_waiting.set()
                return await original_finish_transition()

            coordinator.finish_transition = observed_finish_transition

        if operation_gate is not None:
            original_operation = operation

            async def gated_operation():
                await operation_gate.wait()
                return await original_operation()

            if coordinator is not None:
                gated_operation._transition_coordinator = coordinator
            operation = gated_operation

        return await run_with_heartbeat(
            document,
            processing_repository=processing_repository,
            operation=operation,
            heartbeat_interval_seconds=0.001,
        )

    monkeypatch.setattr(
        processor_module,
        "run_with_heartbeat",
        fast_heartbeat,
    )
    monkeypatch.setattr(
        processor_module,
        "read_claimed_pdf",
        AsyncMock(return_value=b"%PDF-test"),
    )


def _listen_for_heartbeat_diagnostic():
    diagnostic_recorded = asyncio.Event()

    class _DiagnosticHandler(logging.Handler):
        def emit(self, record):
            if "heartbeat" in record.getMessage().lower():
                diagnostic_recorded.set()

    root_logger = logging.getLogger()
    handler = _DiagnosticHandler(level=logging.WARNING)
    root_logger.addHandler(handler)
    return diagnostic_recorded, root_logger, handler


async def _wait_for_diagnostic_before_cancellation(
    diagnostic_recorded,
    write_cancelled,
):
    diagnostic_waiter = asyncio.create_task(diagnostic_recorded.wait())
    cancellation_waiter = asyncio.create_task(write_cancelled.wait())
    waiters = (diagnostic_waiter, cancellation_waiter)
    try:
        done, _ = await asyncio.wait(
            waiters,
            timeout=1.0,
            return_when=asyncio.FIRST_COMPLETED,
        )
        assert done, "heartbeat neither logged its diagnostic nor resolved the write"
        assert diagnostic_waiter in done, (
            "write was cancelled before the deferred heartbeat diagnostic"
        )
    finally:
        for waiter in waiters:
            if not waiter.done():
                waiter.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)


def _freeze_retry_clock(monkeypatch, processor_module, now):
    from src.worker.retry_policy import plan_retry as real_plan_retry

    monkeypatch.setattr(
        processor_module,
        "_utc_now",
        lambda: now,
        raising=False,
    )

    def deterministic_plan_retry(*args, **kwargs):
        kwargs.setdefault("uniform", lambda lower, _upper: lower)
        return real_plan_retry(*args, **kwargs)

    monkeypatch.setattr(
        processor_module,
        "plan_retry",
        deterministic_plan_retry,
        raising=False,
    )


@pytest.mark.asyncio
async def test_real_heartbeat_reader_and_fakes_complete_empty_extraction_in_order():
    """Exercise the real heartbeat and reader together, without external services."""
    processor = _load_processor()
    document = _document()
    events = []
    extraction = SimpleNamespace(content="", page_count=0)

    class ProcessingRepository:
        async def renew_processing_lease(self, document_id, worker_id, token):
            events.append(("renew", document_id, worker_id, token))
            return True

        async def record_ms2_attempt(
            self, document_id, worker_id, token, cycle_id
        ):
            events.append(("authorize", document_id, worker_id, token, cycle_id))
            return 3

        async def complete_processing(
            self,
            document_id,
            worker_id,
            token,
            cycle_id,
            attempt_number,
            content,
            page_count,
        ):
            events.append(
                (
                    "complete",
                    document_id,
                    worker_id,
                    token,
                    cycle_id,
                    attempt_number,
                    content,
                    page_count,
                )
            )
            return True

    class GridFS:
        async def read(self, file_id):
            events.append(("gridfs_read", file_id))
            return b"%PDF-real-reader"

    class MS2:
        async def extract(self, pdf_bytes, filename):
            events.append(("extract", pdf_bytes, filename))
            return extraction

    repository = ProcessingRepository()
    breaker = _RecordingCircuitBreaker(events)
    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=GridFS(),
        ms2_client=MS2(),
        circuit_breaker=breaker,
        circuit_breaker_busy_retry_seconds=1.0,
    )

    identity = (document.id, document.worker_id, document.fencing_token)
    assert outcome is processor.ProcessingResult.COMPLETED
    assert events == [
        ("renew", *identity),  # supervisor's initial ownership check
        ("admit",),
        ("renew", *identity),  # reader checks ownership before GridFS
        ("gridfs_read", document.file_id),
        ("renew", *identity),  # reader checks ownership after GridFS
        ("authorize", *identity, document.processing_cycle_id),
        ("extract", b"%PDF-real-reader", document.filename),
        ("record_success",),
        (
            "complete",
            *identity,
            document.processing_cycle_id,
            3,
            "",
            0,
        ),
    ]


@pytest.mark.parametrize(
    ("confirmed", "expected"),
    [
        (True, "COMPLETED"),
        (False, "RESULT_NOT_CONFIRMED"),
    ],
)
@pytest.mark.asyncio
async def test_terminal_write_result_is_returned_without_repeating_operations(
    monkeypatch, confirmed, expected
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 4
    repository.complete_processing.return_value = confirmed

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    processor.read_claimed_pdf.assert_awaited_once()
    repository.record_ms2_attempt.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    ms2.extract.assert_awaited_once_with(b"%PDF-test", document.filename)
    repository.complete_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
        4,
        "extracted text",
        2,
    )
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_initial_ownership_rejection_prevents_read_authorization_and_http():
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.renew_processing_lease.return_value = False

    with pytest.raises(ProcessingLeaseLostError):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    gridfs.read.assert_not_awaited()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_lease_loss_during_real_safe_read_prevents_authorization():
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    # Initial supervisor renew, reader pre-read renew, then reader post-read loss.
    repository.renew_processing_lease.side_effect = [True, True, False]

    with pytest.raises(ProcessingLeaseLostError):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    gridfs.read.assert_awaited_once_with(document.file_id)
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.fail_missing_original.assert_not_awaited()


@pytest.mark.asyncio
async def test_private_snapshot_survives_mutation_of_original_during_read(
    monkeypatch,
):
    processor = _load_processor()
    entered_read = asyncio.Event()
    release_read = asyncio.Event()
    expected = _document()
    document = expected.model_copy(deep=True)
    repository, gridfs, ms2 = _dependencies()
    captured_snapshots = []

    async def blocked_read(snapshot, **_kwargs):
        captured_snapshots.append(snapshot)
        entered_read.set()
        await release_read.wait()
        return b"%PDF-test"

    async def inline_heartbeat(
        snapshot,
        *,
        processing_repository,
        operation,
    ):
        captured_snapshots.append(snapshot)
        return await operation()

    monkeypatch.setattr(processor, "run_with_heartbeat", inline_heartbeat)
    monkeypatch.setattr(processor, "read_claimed_pdf", blocked_read)
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(entered_read.wait(), timeout=1.0)
        document.id = str(ObjectId())
        document.worker_id = "mutated-worker"
        document.fencing_token = "mutated-token"
        document.processing_cycle_id = "mutated-cycle"
        document.file_id = ObjectId()
        document.filename = "mutated.pdf"
        release_read.set()
        assert await task is processor.ProcessingResult.COMPLETED
    finally:
        release_read.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    snapshot = captured_snapshots[0]
    assert snapshot is not document
    assert snapshot.id == expected.id
    assert snapshot.worker_id == expected.worker_id
    assert snapshot.fencing_token == expected.fencing_token
    assert snapshot.processing_cycle_id == expected.processing_cycle_id
    assert snapshot.file_id == expected.file_id
    assert snapshot.filename == expected.filename
    repository.record_ms2_attempt.assert_awaited_once_with(
        expected.id,
        expected.worker_id,
        expected.fencing_token,
        expected.processing_cycle_id,
    )
    ms2.extract.assert_awaited_once_with(b"%PDF-test", expected.filename)
    repository.complete_processing.assert_awaited_once_with(
        expected.id,
        expected.worker_id,
        expected.fencing_token,
        expected.processing_cycle_id,
        1,
        "extracted text",
        2,
    )


@pytest.mark.parametrize(
    "updates",
    [
        {"id": None},
        {"id": "not-an-object-id"},
        {"id": 42},
        {"worker_id": None},
        {"worker_id": ""},
        {"fencing_token": None},
        {"fencing_token": ""},
        {"processing_cycle_id": None},
        {"processing_cycle_id": ""},
        {"file_id": "not-an-object-id"},
        {"filename": None},
        {"filename": ""},
    ],
    ids=[
        "document-id-missing",
        "document-id-invalid",
        "document-id-wrong-type",
        "worker-id-missing",
        "worker-id-empty",
        "fencing-token-missing",
        "fencing-token-empty",
        "cycle-id-missing",
        "cycle-id-empty",
        "file-id-not-object-id",
        "filename-missing",
        "filename-empty",
    ],
)
@pytest.mark.asyncio
async def test_invalid_claim_arguments_are_rejected_before_dependencies(updates):
    processor = _load_processor()
    document = _document(**updates)
    repository, gridfs, ms2 = _dependencies()

    with pytest.raises((TypeError, ValueError)):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    repository.renew_processing_lease.assert_not_awaited()
    repository.record_ms2_attempt.assert_not_awaited()
    gridfs.read.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_atomic_authorization_none_stops_before_http_and_persistence(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(attempt_count=5)
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = None
    repository.fail_exhausted_processing.return_value = False

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.ATTEMPT_NOT_AUTHORIZED
    processor.read_claimed_pdf.assert_awaited_once()
    repository.record_ms2_attempt.assert_awaited_once()
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_authorization_exception_propagates_without_retry_or_http(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    breaker_events = []
    breaker = _RecordingCircuitBreaker(breaker_events)
    error = DatabaseUnavailableError("authorization outcome uncertain")
    repository.record_ms2_attempt.side_effect = error

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
        )

    assert raised.value is error
    repository.record_ms2_attempt.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    assert breaker_events == [("admit",), ("release",)]


@pytest.mark.asyncio
async def test_snapshot_attempt_count_never_replaces_atomic_authorization(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(attempt_count=5)
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 2

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.COMPLETED
    repository.record_ms2_attempt.assert_awaited_once()
    ms2.extract.assert_awaited_once()
    assert repository.complete_processing.await_args.args[4] == 2


@pytest.mark.asyncio
async def test_unclassified_ms2_error_propagates_unchanged(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = MS2TransportError("transport kind is unavailable")
    ms2.extract.side_effect = error

    with pytest.raises(type(error)) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    repository.record_ms2_attempt.assert_awaited_once()
    ms2.extract.assert_awaited_once()
    repository.complete_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "failure_code", "retry_after_seconds"),
    [
        (
            MS2HTTPError(503, "transient", "10"),
            "ms2_http_503",
            10,
        ),
        (
            MS2InvalidResponseError("private invalid response"),
            "ms2_invalid_response",
            0,
        ),
        (
            MS2TransportError(
                "private transport detail",
                transport_kind=TransportKind.TIMEOUT,
            ),
            "ms2_timeout",
            0,
        ),
    ],
    ids=["retry-after", "invalid-response", "typed-timeout"],
)
@pytest.mark.asyncio
async def test_classified_transient_errors_schedule_once_with_authorized_attempt(
    monkeypatch,
    caplog,
    error,
    failure_code,
    retry_after_seconds,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        attempt_count=1,
        processing_cycle_started_at=now - timedelta(minutes=1),
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 4
    repository.schedule_transient_retry.return_value = True
    ms2.extract.side_effect = error

    with caplog.at_level(logging.ERROR, logger=processor.__name__):
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert outcome is processor.ProcessingResult.RETRY_SCHEDULED
    assert ms2.extract.await_count == 1
    repository.schedule_transient_retry.assert_awaited_once()
    args = repository.schedule_transient_retry.await_args.args
    assert args[:5] == (
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
        4,
    )
    assert args[5] == failure_code
    assert args[6] == now + timedelta(seconds=max(8, retry_after_seconds))
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    assert "event_id=worker.ms2.technical_failure" not in caplog.text


@pytest.mark.parametrize(
    ("exhaustion_confirmed", "expected"),
    [
        (True, "FAILED_EXHAUSTED"),
        (False, "RESULT_NOT_CONFIRMED"),
    ],
)
@pytest.mark.asyncio
async def test_rejected_retry_confirms_exhaustion_once(
    monkeypatch, exhaustion_confirmed, expected
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 3
    repository.schedule_transient_retry.return_value = False
    repository.fail_exhausted_processing.return_value = exhaustion_confirmed
    ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    assert ms2.extract.await_count == 1
    repository.schedule_transient_retry.assert_awaited_once()
    assert repository.schedule_transient_retry.await_args.args[6] > now
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    repository.fail_processing.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("exhaustion_confirmed", "expected"),
    [
        (True, "FAILED_EXHAUSTED"),
        (False, "RESULT_NOT_CONFIRMED"),
    ],
)
@pytest.mark.asyncio
async def test_expired_retry_timestamp_confirms_exhaustion_once(
    monkeypatch, exhaustion_confirmed, expected
):
    from src.repository.processing_repository import RetryTimestampExpiredError

    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 2
    repository.schedule_transient_retry.side_effect = (
        RetryTimestampExpiredError("test-only stale schedule")
    )
    repository.fail_exhausted_processing.return_value = exhaustion_confirmed
    ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    assert ms2.extract.await_count == 1
    repository.schedule_transient_retry.assert_awaited_once()
    assert repository.schedule_transient_retry.await_args.args[6] > now
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    repository.complete_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("attempt_number", "cycle_age", "exhaustion_confirmed", "expected"),
    [
        (5, timedelta(minutes=1), True, "FAILED_EXHAUSTED"),
        (5, timedelta(minutes=1), False, "RESULT_NOT_CONFIRMED"),
        (3, timedelta(minutes=11), True, "FAILED_EXHAUSTED"),
        (3, timedelta(minutes=11), False, "RESULT_NOT_CONFIRMED"),
    ],
)
@pytest.mark.asyncio
async def test_retry_policy_exhaustion_requires_confirmed_terminal_write(
    monkeypatch, attempt_number, cycle_age, exhaustion_confirmed, expected
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        attempt_count=attempt_number - 1,
        processing_cycle_started_at=now - cycle_age,
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = attempt_number
    repository.fail_exhausted_processing.return_value = exhaustion_confirmed
    ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    assert ms2.extract.await_count == 1
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    repository.schedule_transient_retry.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhaustion_confirmation_exception_propagates_without_retry(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 2
    repository.schedule_transient_retry.return_value = False
    error = DatabaseUnavailableError("exhaustion result is ambiguous")
    repository.fail_exhausted_processing.side_effect = error
    ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    ms2.extract.assert_awaited_once()
    repository.schedule_transient_retry.assert_awaited_once()
    repository.fail_exhausted_processing.assert_awaited_once()


@pytest.mark.parametrize(
    "error",
    [
        ValueError("programming error, not timestamp expiry"),
        DatabaseUnavailableError("write acknowledgement is ambiguous"),
    ],
    ids=["ordinary-value-error", "ambiguous-persistence-error"],
)
@pytest.mark.asyncio
async def test_retry_write_error_propagates_without_exhaustion_or_repetition(
    monkeypatch, error
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 2
    repository.schedule_transient_retry.side_effect = error
    ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    with pytest.raises(type(error)) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    assert ms2.extract.await_count == 1
    repository.schedule_transient_retry.assert_awaited_once()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_unknown_ms2_exception_propagates_without_policy_writes(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = RuntimeError("unknown extraction failure")
    ms2.extract.side_effect = error

    with pytest.raises(RuntimeError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    ms2.extract.assert_awaited_once()
    repository.fail_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_technical_alert_is_emitted_even_when_failure_write_is_rejected(
    monkeypatch, caplog
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(filename="secret-document-name.pdf")
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 3
    repository.fail_processing.return_value = False
    ms2.extract.side_effect = MS2HTTPError(
        401,
        "unclassified",
        None,
    )

    with caplog.at_level(logging.ERROR, logger=processor.__name__):
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    assert "event_id=worker.ms2.technical_failure" in caplog.text
    assert f"document_id={document.id}" in caplog.text
    assert "error_code=ms2_http_401" in caplog.text
    assert "http_status=401" in caplog.text
    assert "secret-document-name.pdf" not in caplog.text
    assert "MS2 returned HTTP" not in caplog.text
    repository.fail_processing.assert_awaited_once()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("status_code", "failure_code"),
    [
        (400, "ms2_invalid_input"),
        (413, "pdf_too_large"),
        (422, "pdf_unprocessable"),
    ],
)
@pytest.mark.parametrize(
    ("confirmed", "expected"),
    [
        (True, "FAILED_PERMANENT"),
        (False, "RESULT_NOT_CONFIRMED"),
    ],
)
@pytest.mark.asyncio
async def test_known_permanent_http_errors_persist_once_with_exact_failure_code(
    monkeypatch,
    status_code,
    failure_code,
    confirmed,
    expected,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    attempt_number = 4
    repository.record_ms2_attempt.return_value = attempt_number
    repository.fail_processing.return_value = confirmed
    error = MS2HTTPError(status_code, "permanent_input", None)
    ms2.extract.side_effect = error

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    repository.record_ms2_attempt.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    ms2.extract.assert_awaited_once_with(b"%PDF-test", document.filename)
    repository.fail_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
        attempt_number,
        failure_code,
    )
    repository.complete_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_permanent_failure_write_exception_propagates_without_repeating(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 2
    error = DatabaseUnavailableError("permanent failure acknowledgement uncertain")
    repository.fail_processing.side_effect = error
    ms2.extract.side_effect = MS2HTTPError(413, "permanent_input", None)

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    ms2.extract.assert_awaited_once()
    repository.fail_processing.assert_awaited_once()
    repository.complete_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_none_authorization_confirms_exhaustion_when_conditional_write_matches(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(attempt_count=5)
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = None
    repository.fail_exhausted_processing.return_value = True

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.FAILED_EXHAUSTED
    repository.record_ms2_attempt.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhaustion_write_exception_propagates_without_http(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = None
    error = DatabaseUnavailableError("exhaustion write unavailable")
    repository.fail_exhausted_processing.side_effect = error

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    repository.record_ms2_attempt.assert_awaited_once()
    repository.fail_exhausted_processing.assert_awaited_once()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "action", "failure_code", "alert_status"),
    [
        (MS2HTTPError(503, "transient", "3"), "RETRY", "ms2_http_503", None),
        (
            MS2HTTPError(404, "unclassified", "private body"),
            "FAIL_TECHNICAL",
            "ms2_http_404",
            404,
        ),
        (
            MS2HTTPError(401, "unclassified", None),
            "FAIL_TECHNICAL",
            "ms2_http_401",
            401,
        ),
        (
            MS2HTTPError(403, "unclassified", None),
            "FAIL_TECHNICAL",
            "ms2_http_403",
            403,
        ),
        (
            MS2HTTPError(418, "unclassified", None),
            "FAIL_TECHNICAL",
            "ms2_http_unclassified",
            418,
        ),
        (
            MS2HTTPError(400, "unclassified", None),
            "FAIL_INPUT",
            "ms2_invalid_input",
            None,
        ),
        (
            MS2HTTPError(404, "permanent_input", None),
            "FAIL_TECHNICAL",
            "ms2_http_404",
            404,
        ),
    ],
    ids=[
        "retryable-http",
        "technical-http",
        "technical-401",
        "technical-403",
        "technical-unclassified",
        "input-status-wrong-classification",
        "technical-status-wrong-classification",
    ],
)
@pytest.mark.asyncio
async def test_http_errors_follow_real_classifier_action(
    monkeypatch, caplog, error, action, failure_code, alert_status
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        filename="private-filename.pdf",
        attempt_count=1,
        processing_cycle_started_at=now - timedelta(minutes=1),
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 3
    repository.fail_processing.return_value = True
    repository.schedule_transient_retry.return_value = True
    ms2.extract.side_effect = error

    with caplog.at_level(logging.ERROR, logger=processor.__name__):
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    expected_result = {
        "RETRY": processor.ProcessingResult.RETRY_SCHEDULED,
        "FAIL_INPUT": processor.ProcessingResult.FAILED_PERMANENT,
        "FAIL_TECHNICAL": processor.ProcessingResult.FAILED_TECHNICAL,
    }[action]
    assert outcome is expected_result
    ms2.extract.assert_awaited_once()
    if action == "RETRY":
        repository.schedule_transient_retry.assert_awaited_once()
        assert repository.schedule_transient_retry.await_args.args[4:6] == (
            3,
            failure_code,
        )
        repository.fail_processing.assert_not_awaited()
        repository.fail_exhausted_processing.assert_not_awaited()
    else:
        repository.fail_processing.assert_awaited_once()
        assert repository.fail_processing.await_args.args[4:] == (
            3,
            failure_code,
        )
        repository.schedule_transient_retry.assert_not_awaited()
        repository.fail_exhausted_processing.assert_not_awaited()

    event = "event_id=worker.ms2.technical_failure"
    if action == "FAIL_TECHNICAL":
        assert event in caplog.text
        assert f"document_id={document.id}" in caplog.text
        assert f"error_code={failure_code}" in caplog.text
        assert f"http_status={alert_status}" in caplog.text
        assert error.__class__.__name__ not in caplog.text
        assert "private body" not in caplog.text
        assert "private-filename.pdf" not in caplog.text
    else:
        assert event not in caplog.text

    repository.complete_processing.assert_not_awaited()
    assert ms2.extract.await_count == 1


@pytest.mark.asyncio
async def test_ms2_http_error_outside_extract_is_not_treated_as_permanent(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = MS2HTTPError(400, "permanent_input", None)
    repository.record_ms2_attempt.side_effect = error

    with pytest.raises(MS2HTTPError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    repository.record_ms2_attempt.assert_awaited_once()
    ms2.extract.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_confirmed_permanent_failure_wins_concurrent_heartbeat_completion(
    monkeypatch,
):
    processor = _load_processor()
    allow_operation_to_start = asyncio.Event()
    periodic_renewal_started = asyncio.Event()
    release_periodic_renewal = asyncio.Event()
    renewal_finished = asyncio.Event()
    fail_processing_started = asyncio.Event()
    allow_failure_to_finish = asyncio.Event()
    failure_persisted = asyncio.Event()
    write_cancelled = asyncio.Event()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 1
    ms2.extract.side_effect = MS2HTTPError(422, "permanent_input", None)

    async def renew(*_args):
        if repository.renew_processing_lease.await_count == 1:
            return True
        periodic_renewal_started.set()
        await release_periodic_renewal.wait()
        renewal_finished.set()
        return False

    async def fail_processing(*_args):
        fail_processing_started.set()
        try:
            await allow_failure_to_finish.wait()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise
        failure_persisted.set()
        return True

    repository.renew_processing_lease.side_effect = renew
    repository.fail_processing.side_effect = fail_processing
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
    )

    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(periodic_renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        await asyncio.wait_for(fail_processing_started.wait(), timeout=1.0)
        assert not release_periodic_renewal.is_set()
        release_periodic_renewal.set()
        allow_failure_to_finish.set()
        await asyncio.wait_for(renewal_finished.wait(), timeout=1.0)
        await asyncio.wait_for(failure_persisted.wait(), timeout=1.0)
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_operation_to_start.set()
        release_periodic_renewal.set()
        allow_failure_to_finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is processor.ProcessingResult.FAILED_PERMANENT
    assert failure_persisted.is_set()
    assert periodic_renewal_started.is_set()
    assert renewal_finished.is_set()
    assert not write_cancelled.is_set()
    repository.fail_processing.assert_awaited_once()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.parametrize(
    "error",
    [
        AutoReconnect("temporary GridFS read failure"),
        DatabaseUnavailableError("GridFS temporarily unavailable"),
        CorruptGridFile("GridFS chunks are corrupt"),
    ],
    ids=["temporary-driver-error", "database-unavailable", "corrupt-gridfs"],
)
@pytest.mark.asyncio
async def test_gridfs_read_error_propagates_without_consuming_attempt(
    monkeypatch,
    error,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    processor.read_claimed_pdf.side_effect = error

    with pytest.raises(type(error)) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.fail_missing_original.assert_not_awaited()


@pytest.mark.parametrize(
    ("attempt_count", "last_attempt_at"),
    [
        (0, None),
        (2, datetime(2026, 1, 2, 1, 0, 0, tzinfo=timezone.utc)),
    ],
    ids=["first-extraction", "prior-extraction-history"],
)
@pytest.mark.asyncio
async def test_confirmed_missing_original_fails_without_authorizing_extraction(
    monkeypatch,
    attempt_count,
    last_attempt_at,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document(
        attempt_count=attempt_count,
        last_attempt_at=last_attempt_at,
    )
    repository, gridfs, ms2 = _dependencies()
    processor.read_claimed_pdf.side_effect = NoFile("missing original record")
    events = []
    breaker = _RecordingCircuitBreaker(events)

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=breaker,
    )

    assert outcome is processor.ProcessingResult.FAILED_TECHNICAL
    repository.fail_missing_original.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
        file_id=document.file_id,
        expected_attempt_count=attempt_count,
        expected_last_attempt_at=last_attempt_at,
    )
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()
    assert events == [("admit",), ("release",)]
    assert breaker.state is CircuitBreakerState.CLOSED


@pytest.mark.asyncio
async def test_rejected_missing_original_transition_remains_unconfirmed(monkeypatch):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    processor.read_claimed_pdf.side_effect = NoFile("missing original record")
    repository.fail_missing_original.return_value = False

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    repository.fail_missing_original.assert_awaited_once()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.parametrize("applied", [True, False], ids=["applied", "not-applied"])
@pytest.mark.asyncio
async def test_ambiguous_missing_original_transition_is_observed_once(
    monkeypatch,
    applied,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    processor.read_claimed_pdf.side_effect = NoFile("missing original record")
    repository.fail_missing_original.side_effect = AutoReconnect(
        "ambiguous missing-original transition acknowledgement"
    )
    repository.observe_transition_state.return_value = (
        {
            "_id": document.id,
            "status": "failed",
            "processing_cycle_id": document.processing_cycle_id,
            "worker_id": document.worker_id,
            "fencing_token": document.fencing_token,
            "file_id": document.file_id,
            "attempt_count": document.attempt_count,
            "last_attempt_at": document.last_attempt_at,
            "last_error": "pdf_original_missing",
        }
        if applied
        else None
    )

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    repository.fail_missing_original.assert_awaited_once()
    repository.observe_transition_state.assert_awaited_once()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_original_transition_waits_for_inflight_heartbeat(
    monkeypatch,
):
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    read_started = asyncio.Event()
    release_missing_read = asyncio.Event()
    periodic_renewal_started = asyncio.Event()
    release_periodic_renewal = asyncio.Event()
    periodic_renewal_finished = asyncio.Event()
    transition_write_started = asyncio.Event()
    release_transition_acknowledgement = asyncio.Event()
    transition_acknowledgement_returned = asyncio.Event()
    renewals = 0

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        periodic_renewal_started.set()
        await release_periodic_renewal.wait()
        periodic_renewal_finished.set()
        return True

    async def read_missing_original(*_args, **_kwargs):
        read_started.set()
        await release_missing_read.wait()
        raise NoFile("missing original record")

    async def persist_missing_original(*_args, **_kwargs):
        transition_write_started.set()
        await release_transition_acknowledgement.wait()
        transition_acknowledgement_returned.set()
        return True

    repository.renew_processing_lease.side_effect = renew
    repository.fail_missing_original.side_effect = persist_missing_original
    events = []
    breaker = _RecordingCircuitBreaker(events)
    _run_with_fast_heartbeat(monkeypatch, processor)
    processor.read_claimed_pdf.side_effect = read_missing_original
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
        )
    )
    try:
        await asyncio.wait_for(read_started.wait(), timeout=1.0)
        await asyncio.wait_for(
            periodic_renewal_started.wait(),
            timeout=1.0,
        )
        release_missing_read.set()
        transition_waiter = asyncio.create_task(
            transition_write_started.wait()
        )
        try:
            done, _ = await asyncio.wait(
                {task, transition_waiter},
                timeout=1.0,
                return_when=asyncio.FIRST_COMPLETED,
            )
            assert done, "missing-original handling neither transitioned nor ended"
            if task in done:
                # Before the new path exists, NoFile escapes directly. Surface
                # that RED behavior rather than reporting an event timeout.
                await task
            assert transition_waiter in done
        finally:
            if not transition_waiter.done():
                transition_waiter.cancel()
            await asyncio.gather(transition_waiter, return_exceptions=True)
        assert not periodic_renewal_finished.is_set()
        release_transition_acknowledgement.set()
        await asyncio.wait_for(
            transition_acknowledgement_returned.wait(),
            timeout=1.0,
        )
        assert not task.done()
        release_periodic_renewal.set()
        await asyncio.wait_for(
            periodic_renewal_finished.wait(),
            timeout=1.0,
        )
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        release_missing_read.set()
        release_transition_acknowledgement.set()
        release_periodic_renewal.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is processor.ProcessingResult.FAILED_TECHNICAL
    assert repository.fail_missing_original.await_count == 1
    assert repository.observe_transition_state.await_count == 0
    assert repository.record_ms2_attempt.await_count == 0
    assert ms2.extract.await_count == 0
    assert events == [("admit",), ("release",)]
    assert breaker.state is CircuitBreakerState.CLOSED


@pytest.mark.asyncio
async def test_persistence_exception_propagates_without_repeating_write_or_extract(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = DatabaseUnavailableError("completion acknowledgement uncertain")
    repository.complete_processing.side_effect = error

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    ms2.extract.assert_awaited_once()
    repository.complete_processing.assert_awaited_once()


async def _run_ambiguous_transition_case(
    monkeypatch,
    transition,
    write_error,
    observation="matching",
    capture=None,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    attempt_count = 4 if transition == "exhausted" else 0
    cycle_age = (
        timedelta(minutes=9, seconds=50)
        if transition == "breaker"
        else timedelta(minutes=1)
    )
    document = _document(
        attempt_count=attempt_count,
        processing_cycle_started_at=now - cycle_age,
    )
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = attempt_count + 1
    breaker_events = []
    observed_states = []
    breaker = _RecordingCircuitBreaker(breaker_events)

    if transition == "complete":
        repository.complete_processing.side_effect = write_error
    elif transition == "fail":
        ms2.extract.side_effect = MS2HTTPError(400, "permanent_input", None)
        repository.fail_processing.side_effect = write_error
    elif transition == "exhausted":
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)
        repository.fail_exhausted_processing.side_effect = write_error
    elif transition == "retry":
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)
        repository.schedule_transient_retry.side_effect = write_error
    elif transition == "breaker":
        breaker = _open_breaker(_FakeMonotonicClock())
        repository.release_for_circuit_open.side_effect = write_error
    else:
        raise AssertionError(f"unsupported transition: {transition}")

    async def observe(_document_id, *, timeout_seconds):
        assert timeout_seconds == 0.25
        if observation == "negative":
            return None
        if observation == "timeout":
            raise TimeoutError("observation timed out")
        if observation == "unavailable":
            raise _ambiguous_database_error("observation unavailable")
        if observation == "cancel":
            raise asyncio.CancelledError()

        state = {
            "_id": ObjectId(document.id),
            "status": "completed",
            "processing_cycle_id": document.processing_cycle_id,
            "worker_id": document.worker_id,
            "fencing_token": document.fencing_token,
            "attempt_count": attempt_count + 1,
            "content": "extracted text",
            "page_count": 2,
        }
        if transition == "fail":
            state.update(
                status="failed",
                last_error="ms2_invalid_input",
            )
            state.pop("content")
            state.pop("page_count")
        elif transition == "exhausted":
            state.update(
                status="failed",
                last_error="attempts_exhausted",
            )
            state.pop("content")
            state.pop("page_count")
        elif transition == "retry":
            requested_retry_at = (
                repository.schedule_transient_retry.await_args.args[6]
            )
            cycle_deadline = (
                document.processing_cycle_started_at + timedelta(minutes=10)
            )
            assert requested_retry_at < cycle_deadline
            state.update(
                status="pending",
                last_error="ms2_http_503",
                next_retry_at=min(requested_retry_at, cycle_deadline),
            )
            state.pop("content")
            state.pop("page_count")
            state.pop("worker_id")
            state.pop("fencing_token")
        elif transition == "breaker":
            requested_retry_at = (
                repository.release_for_circuit_open.await_args.args[5]
            )
            cycle_deadline = (
                document.processing_cycle_started_at + timedelta(minutes=10)
            )
            assert requested_retry_at > cycle_deadline
            state.update(
                status="pending",
                attempt_count=attempt_count,
                next_retry_at=min(requested_retry_at, cycle_deadline),
            )
            assert state["next_retry_at"] == cycle_deadline
            state.pop("content")
            state.pop("page_count")
            state.pop("worker_id")
            state.pop("fencing_token")
        if observation == "different-id":
            state["_id"] = ObjectId()
        elif observation == "different-owner":
            state["worker_id"] = "successor-worker"
        elif observation == "different-cycle":
            state["processing_cycle_id"] = "successor-cycle"
        elif observation == "different-fence":
            state["fencing_token"] = "successor-fence"
        elif observation == "different-state":
            state["status"] = "processing"
        observed_states.append(state)
        return state

    repository.observe_transition_state.side_effect = observe
    if capture is not None:
        capture.update(
            processor=processor,
            repository=repository,
            gridfs=gridfs,
            ms2=ms2,
            document=document,
            breaker=breaker,
            breaker_events=breaker_events,
            observed_states=observed_states,
        )
    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=breaker,
    )
    return outcome, processor, repository, gridfs, ms2, document


@pytest.mark.parametrize(
    "transition",
    ["complete", "fail", "exhausted", "retry", "breaker"],
)
@pytest.mark.asyncio
async def test_ambiguous_transition_observation_never_confirms_or_repeats(
    monkeypatch,
    transition,
    caplog,
):
    error = _ambiguous_database_error()
    dependencies = {}

    outcome, processor, repository, _gridfs, ms2, _document = (
        await _run_ambiguous_transition_case(
            monkeypatch,
            transition,
            error,
            capture=dependencies,
        )
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    expected_operation = {
        "complete": "complete_processing",
        "fail": "fail_processing",
        "exhausted": "fail_exhausted_processing",
        "retry": "schedule_transient_retry",
        "breaker": "release_for_circuit_open",
    }[transition]
    _assert_resolution_log(
        caplog,
        "OBSERVED_UNCONFIRMED",
        expected_operation,
        _document,
        error,
    )
    repository.observe_transition_state.assert_awaited_once()
    assert repository.observe_transition_state.await_args.args == (_document.id,)
    observed = dependencies["observed_states"][0]
    assert observed["_id"] == ObjectId(_document.id)
    assert observed["processing_cycle_id"] == _document.processing_cycle_id
    if transition in {"retry", "breaker"}:
        observation = dependencies["observed_states"][0]
        assert "worker_id" not in observation
        assert "fencing_token" not in observation
        assert observed["status"] == "pending"
        assert observed["attempt_count"] == (
            _document.attempt_count + 1
            if transition == "retry"
            else _document.attempt_count
        )
        assert observed["next_retry_at"] <= (
            _document.processing_cycle_started_at + timedelta(minutes=10)
        )
        if transition == "retry":
            assert observed["last_error"] == "ms2_http_503"
    else:
        assert observed["worker_id"] == _document.worker_id
        assert observed["fencing_token"] == _document.fencing_token
        assert observed["attempt_count"] == _document.attempt_count + 1
        if transition == "complete":
            assert observed["status"] == "completed"
            assert observed["content"] == "extracted text"
            assert observed["page_count"] == 2
        else:
            assert observed["status"] == "failed"
            assert observed["last_error"] == (
                "ms2_invalid_input"
                if transition == "fail"
                else "attempts_exhausted"
            )
    assert repository.observe_transition_state.await_args.kwargs == {
        "timeout_seconds": 0.25
    }
    transition_methods = {
        "complete": "complete_processing",
        "fail": "fail_processing",
        "exhausted": "fail_exhausted_processing",
        "retry": "schedule_transient_retry",
        "breaker": "release_for_circuit_open",
    }
    for method_name in transition_methods.values():
        method = getattr(repository, method_name)
        if method_name == transition_methods[transition]:
            method.assert_awaited_once()
        else:
            method.assert_not_awaited()
    if transition == "breaker":
        repository.record_ms2_attempt.assert_not_awaited()
    else:
        repository.record_ms2_attempt.assert_awaited_once()
    assert ms2.extract.await_count == (0 if transition == "breaker" else 1)


@pytest.mark.parametrize(
    "error_factory",
    [
        lambda: _ambiguous_database_error("db unavailable"),
        lambda: AutoReconnect("reconnect"),
        lambda: ConnectionFailure("connection failed"),
        lambda: NetworkTimeout("network timeout"),
        lambda: ServerSelectionTimeoutError("selection timeout"),
        lambda: WriteConcernError("write concern not met"),
        lambda: WTimeoutError("write timed out"),
    ],
    ids=[
        "database-unavailable",
        "auto-reconnect",
        "connection-failure",
        "network-timeout",
        "server-selection-timeout",
        "write-concern-error",
        "write-timeout",
    ],
)
@pytest.mark.asyncio
async def test_ambiguous_persistence_errors_use_bounded_observation(
    monkeypatch,
    error_factory,
):
    error = error_factory()
    if isinstance(error, DatabaseUnavailableError):
        error.__cause__ = NetworkTimeout("underlying timeout")

    outcome, processor, repository, _gridfs, _ms2, _document = (
        await _run_ambiguous_transition_case(
            monkeypatch,
            "complete",
            error,
        )
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_awaited_once()


@pytest.mark.parametrize(
    "observation",
    [
        "different-id",
        "different-owner",
        "different-cycle",
        "different-fence",
        "different-state",
        "negative",
        "unavailable",
        "timeout",
    ],
)
@pytest.mark.asyncio
async def test_unmatched_or_unavailable_observation_preserves_uncertainty(
    monkeypatch,
    observation,
    caplog,
):
    error = _ambiguous_database_error()

    outcome, processor, repository, _gridfs, _ms2, _document = (
        await _run_ambiguous_transition_case(
            monkeypatch,
            "complete",
            error,
            observation=observation,
        )
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_awaited_once()
    _assert_resolution_log(
        caplog,
        "UNKNOWN",
        "complete_processing",
        _document,
        error,
    )


@pytest.mark.asyncio
async def test_cancelled_observation_propagates_without_compensation(monkeypatch):
    error = _ambiguous_database_error()
    dependencies = {}

    with pytest.raises(asyncio.CancelledError):
        await _run_ambiguous_transition_case(
            monkeypatch,
            "complete",
            error,
            observation="cancel",
            capture=dependencies,
        )

    repository = dependencies["repository"]
    ms2 = dependencies["ms2"]
    breaker = dependencies["breaker"]
    assert repository.complete_processing.await_count == 1
    assert repository.observe_transition_state.await_count == 1
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()
    ms2.extract.assert_awaited_once()
    assert breaker.state is CircuitBreakerState.CLOSED
    assert dependencies["breaker_events"] == [
        ("admit",),
        ("record_success",),
    ]


@pytest.mark.parametrize(
    "error",
    [
        ValueError("invalid local value"),
        RuntimeError("programming error"),
        OperationFailure("unrelated command failure", 2),
        DatabaseUnavailableError("missing underlying cause"),
        asyncio.CancelledError(),
    ],
    ids=[
        "validation",
        "programming",
        "unrelated-command",
        "unclassified-database-unavailable",
        "cancelled-write",
    ],
)
@pytest.mark.asyncio
async def test_non_ambiguous_errors_and_write_cancellation_are_not_observed(
    monkeypatch,
    error,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.complete_processing.side_effect = error

    with pytest.raises(type(error)) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )

    assert raised.value is error
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()
    ms2.extract.assert_awaited_once()


@pytest.mark.asyncio
async def test_lease_loss_during_http_cancels_operation_without_persisting(
    monkeypatch,
):
    processor = _load_processor()
    from src.worker.heartbeat import run_with_heartbeat

    http_started = asyncio.Event()
    http_cancelled = asyncio.Event()
    document = _document()
    renew_count = 0
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = 1

    async def renew(*_args):
        nonlocal renew_count
        renew_count += 1
        if renew_count == 1:
            return True
        await http_started.wait()
        return False

    async def blocked_extract(*_args):
        http_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            http_cancelled.set()
            raise

    repository.renew_processing_lease.side_effect = renew
    ms2.extract.side_effect = blocked_extract

    async def fast_heartbeat(
        snapshot,
        *,
        processing_repository,
        operation,
    ):
        return await run_with_heartbeat(
            snapshot,
            processing_repository=processing_repository,
            operation=operation,
            heartbeat_interval_seconds=0.001,
        )

    monkeypatch.setattr(processor, "run_with_heartbeat", fast_heartbeat)
    monkeypatch.setattr(
        processor,
        "read_claimed_pdf",
        AsyncMock(return_value=b"%PDF-test"),
    )

    with pytest.raises(ProcessingLeaseLostError):
        await asyncio.wait_for(
            _process(
                processor,
                document,
                processing_repository=repository,
                gridfs_repository=gridfs,
                ms2_client=ms2,
            ),
            timeout=1.0,
        )

    assert http_started.is_set()
    assert http_cancelled.is_set()
    repository.record_ms2_attempt.assert_awaited_once()
    repository.complete_processing.assert_not_awaited()


def _ceil_bson_utc(value):
    remainder = value.microsecond % 1000
    if remainder:
        value += timedelta(microseconds=1000 - remainder)
    return value


@pytest.mark.parametrize(
    ("rejection", "clock_value", "poll_interval", "delay"),
    [
        ("open", 24.0, 2.5, 6.0),
        ("open", 29.75, 2.5, 2.5),
        ("open", 29.9996, 0.0004, 0.0004),
        ("half-open-busy", 30.0, 2.5, 2.5),
    ],
)
@pytest.mark.asyncio
async def test_circuit_rejection_releases_without_read_authorization_or_http(
    monkeypatch,
    caplog,
    rejection,
    clock_value,
    poll_interval,
    delay,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(processor, "_utc_now", lambda: now, raising=False)
    document = _document(
        attempt_count=3,
        correlation_id="breaker-rejection-correlation",
    )
    repository, gridfs, ms2 = _dependencies()
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = clock_value
    if rejection == "half-open-busy":
        probe = breaker.admit()
        assert isinstance(probe, Admitted)

    with caplog.at_level(logging.INFO, logger=processor.__name__):
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=poll_interval,
        )

    assert outcome is processor.ProcessingResult.CIRCUIT_BREAKER_RELEASED
    gridfs.read.assert_not_awaited()
    processor.read_claimed_pdf.assert_not_awaited()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.release_for_circuit_open.assert_awaited_once()
    args = repository.release_for_circuit_open.await_args.args
    assert args[:5] == (
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
        document.attempt_count,
    )
    assert args[5] == _ceil_bson_utc(now + timedelta(seconds=delay))
    repository.fail_exhausted_processing.assert_not_awaited()
    rejected_events = [
        record
        for record in caplog.records
        if getattr(record, "event", None) == "worker.circuit_breaker.rejected"
    ]
    assert len(rejected_events) == 1
    event = rejected_events[0]
    assert event.correlation_id_hash == hashlib.sha256(
        b"breaker-rejection-correlation"
    ).hexdigest()
    assert event.reason == (
        "half_open_busy" if rejection == "half-open-busy" else "open"
    )
    assert "breaker-rejection-correlation" not in caplog.text
    if rejection == "half-open-busy":
        assert breaker.state is CircuitBreakerState.HALF_OPEN
    else:
        assert breaker.state is CircuitBreakerState.OPEN


@pytest.mark.parametrize(
    (
        "release_outcome",
        "exhausted_confirmed",
        "expected",
        "attempt_count",
        "cycle_age",
    ),
    [
        ("false", False, "RESULT_NOT_CONFIRMED", 0, timedelta(minutes=1)),
        ("false", True, "FAILED_EXHAUSTED", 5, timedelta(minutes=1)),
        ("false", True, "FAILED_EXHAUSTED", 1, timedelta(minutes=11)),
        ("expired", False, "RESULT_NOT_CONFIRMED", 0, timedelta(minutes=1)),
        ("expired", True, "FAILED_EXHAUSTED", 5, timedelta(minutes=1)),
    ],
)
@pytest.mark.asyncio
async def test_circuit_release_rejection_or_expired_timestamp_checks_exhaustion_once(
    monkeypatch,
    release_outcome,
    exhausted_confirmed,
    expected,
    attempt_count,
    cycle_age,
):
    from src.repository.processing_repository import RetryTimestampExpiredError

    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    monkeypatch.setattr(processor, "_utc_now", lambda: now, raising=False)
    document = _document(
        attempt_count=attempt_count,
        processing_cycle_started_at=now - cycle_age,
    )
    repository, gridfs, ms2 = _dependencies()
    repository.fail_exhausted_processing.return_value = exhausted_confirmed
    if release_outcome == "false":
        repository.release_for_circuit_open.return_value = False
    else:
        repository.release_for_circuit_open.side_effect = (
            RetryTimestampExpiredError("stale test timestamp")
        )
    breaker = _open_breaker(_FakeMonotonicClock())

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=breaker,
        circuit_breaker_busy_retry_seconds=1.0,
    )

    assert outcome is getattr(processor.ProcessingResult, expected)
    repository.release_for_circuit_open.assert_awaited_once()
    assert repository.release_for_circuit_open.await_args.args[4] == attempt_count
    repository.fail_exhausted_processing.assert_awaited_once_with(
        document.id,
        document.worker_id,
        document.fencing_token,
        document.processing_cycle_id,
    )
    gridfs.read.assert_not_awaited()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()


@pytest.mark.parametrize(
    "error",
    [
        ValueError("ordinary programming error"),
        DatabaseUnavailableError("ambiguous circuit release"),
    ],
    ids=["value-error", "ambiguous-mongo-error"],
)
@pytest.mark.asyncio
async def test_circuit_release_persistence_errors_propagate_without_compensation(
    monkeypatch, error
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.release_for_circuit_open.side_effect = error
    breaker = _open_breaker(_FakeMonotonicClock())

    with pytest.raises(type(error)) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    assert raised.value is error
    repository.release_for_circuit_open.assert_awaited_once()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()


@pytest.mark.parametrize(
    ("outcome_kind", "expected_state"),
    [
        ("success", CircuitBreakerState.CLOSED),
        ("eligible-failure", CircuitBreakerState.OPEN),
        ("neutral-failure", CircuitBreakerState.HALF_OPEN),
    ],
)
@pytest.mark.asyncio
async def test_half_open_ms2_outcome_resolves_breaker_before_document_write(
    monkeypatch, caplog, outcome_kind, expected_state
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        correlation_id="breaker-transition-correlation",
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    repository.schedule_transient_retry.return_value = True
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0
    if outcome_kind == "eligible-failure":
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)
    elif outcome_kind == "neutral-failure":
        ms2.extract.side_effect = MS2HTTPError(400, "permanent_input", None)

    with caplog.at_level(logging.INFO, logger=processor.__name__):
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    assert breaker.state is expected_state
    ms2.extract.assert_awaited_once()
    if outcome_kind == "success":
        assert outcome is processor.ProcessingResult.COMPLETED
        repository.complete_processing.assert_awaited_once()
    elif outcome_kind == "eligible-failure":
        assert outcome is processor.ProcessingResult.RETRY_SCHEDULED
        repository.schedule_transient_retry.assert_awaited_once()
    else:
        assert outcome is processor.ProcessingResult.FAILED_PERMANENT
        repository.fail_processing.assert_awaited_once()
    transitions = [
        record
        for record in caplog.records
        if getattr(record, "event", None)
        == "worker.circuit_breaker.transition"
    ]
    expected_edges = [("open", "half_open")]
    if outcome_kind == "success":
        expected_edges.append(("half_open", "closed"))
    elif outcome_kind == "eligible-failure":
        expected_edges.append(("half_open", "open"))
    assert [
        (record.state_from, record.state_to) for record in transitions
    ] == expected_edges
    expected_hash = hashlib.sha256(
        b"breaker-transition-correlation"
    ).hexdigest()
    assert all(record.correlation_id_hash == expected_hash for record in transitions)
    assert "breaker-transition-correlation" not in caplog.text


@pytest.mark.asyncio
async def test_classified_ms2_failure_is_recorded_before_retry_persistence(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    events = []
    clock = _FakeMonotonicClock()

    class OrderedCircuitBreaker(CircuitBreaker):
        def __init__(self, **kwargs):
            self.record_events = False
            super().__init__(**kwargs)

        def admit(self):
            if self.record_events:
                events.append("admit")
            return super().admit()

        def record_error(self, permit, category):
            if self.record_events:
                events.append("record_error")
            return super().record_error(permit, category)

    breaker = OrderedCircuitBreaker(monotonic_clock=clock)
    # Put this real breaker into HALF-OPEN using the same five-failure contract.
    for _ in range(5):
        admission = breaker.admit()
        assert isinstance(admission, Admitted)
        assert breaker.record_error(
            admission.permit,
            _classified_error(MS2HTTPError(503, "transient", None)),
        )
    clock.value = 30.0
    events.clear()
    breaker.record_events = True

    async def read_pdf(*_args, **_kwargs):
        events.append("read")
        return b"%PDF-test"

    async def authorize(*_args):
        events.append("authorize")
        return 1

    async def extract(*_args):
        events.append("http")
        raise MS2HTTPError(503, "transient", None)

    async def schedule(*_args):
        events.append("retry_persist")
        return True

    monkeypatch.setattr(processor, "read_claimed_pdf", read_pdf)
    repository.record_ms2_attempt.side_effect = authorize
    repository.schedule_transient_retry.side_effect = schedule
    ms2.extract.side_effect = extract

    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=breaker,
        circuit_breaker_busy_retry_seconds=1.0,
    )

    assert outcome is processor.ProcessingResult.RETRY_SCHEDULED
    assert events == [
        "admit",
        "read",
        "authorize",
        "http",
        "record_error",
        "retry_persist",
    ]
    assert breaker.state is CircuitBreakerState.OPEN


@pytest.mark.parametrize("cancel_during", ["authorization", "http"])
@pytest.mark.asyncio
async def test_cancellation_releases_half_open_permit_neutrally(
    monkeypatch, cancel_during
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0
    entered = asyncio.Event()

    async def blocked(*_args):
        entered.set()
        await asyncio.Future()

    if cancel_during == "authorization":
        repository.record_ms2_attempt.side_effect = blocked
    else:
        ms2.extract.side_effect = blocked

    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert breaker.state is CircuitBreakerState.HALF_OPEN
    assert isinstance(breaker.admit(), Admitted)


@pytest.mark.asyncio
async def test_ownership_loss_during_pdf_read_releases_half_open_permit(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    processor.read_claimed_pdf.side_effect = ProcessingLeaseLostError(
        "lease lost during PDF read"
    )
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0

    with pytest.raises(ProcessingLeaseLostError):
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    repository.record_ms2_attempt.assert_not_awaited()
    ms2.extract.assert_not_awaited()
    repository.fail_missing_original.assert_not_awaited()
    assert breaker.state is CircuitBreakerState.HALF_OPEN
    assert isinstance(breaker.admit(), Admitted)


@pytest.mark.asyncio
async def test_generation_change_during_attempt_authorization_does_not_readmit_or_discard_result(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    authorization_started = asyncio.Event()
    finish_authorization = asyncio.Event()
    clock = _FakeMonotonicClock()
    category = _classified_error(MS2HTTPError(503, "transient", None))

    class TrackingCircuitBreaker(CircuitBreaker):
        def __init__(self):
            super().__init__(monotonic_clock=clock)
            self.admissions = 0
            self.resolutions = []

        def admit(self):
            self.admissions += 1
            return super().admit()

        def record_success(self, permit):
            result = super().record_success(permit)
            self.resolutions.append(result)
            return result

    breaker = TrackingCircuitBreaker()

    async def blocked_authorization(*_args):
        authorization_started.set()
        await finish_authorization.wait()
        return 1

    repository.record_ms2_attempt.side_effect = blocked_authorization
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )
    )
    try:
        await asyncio.wait_for(authorization_started.wait(), timeout=1.0)
        old_generation_permits = [breaker.admit().permit for _ in range(5)]
        for permit in old_generation_permits:
            assert breaker.record_error(permit, category)
        assert breaker.state is CircuitBreakerState.OPEN

        finish_authorization.set()
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        finish_authorization.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is processor.ProcessingResult.COMPLETED
    assert breaker.admissions == 6  # one processor admission plus five test calls
    assert breaker.resolutions == [False]
    ms2.extract.assert_awaited_once()
    repository.complete_processing.assert_awaited_once()


@pytest.mark.asyncio
async def test_unknown_ms2_exception_releases_half_open_permit_neutrally(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = RuntimeError("unclassified upstream failure")
    ms2.extract.side_effect = error
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0

    with pytest.raises(RuntimeError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    assert raised.value is error
    assert breaker.state is CircuitBreakerState.HALF_OPEN
    assert isinstance(breaker.admit(), Admitted)
    repository.complete_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_attempt_not_authorized_releases_permit_before_exhaustion_write(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.record_ms2_attempt.return_value = None
    repository.fail_exhausted_processing.return_value = True
    events = []

    class OrderedCircuitBreaker(_RecordingCircuitBreaker):
        pass

    class OrderedRepository:
        def __getattr__(self, name):
            return getattr(repository, name)

        async def record_ms2_attempt(self, *args):
            events.append(("authorize",))
            return None

        async def fail_exhausted_processing(self, *args):
            events.append(("exhausted",))
            return True

    breaker = OrderedCircuitBreaker(events)
    outcome = await _process(
        processor,
        document,
        processing_repository=OrderedRepository(),
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=breaker,
        circuit_breaker_busy_retry_seconds=1.0,
    )

    assert outcome is processor.ProcessingResult.FAILED_EXHAUSTED
    assert events == [("admit",), ("authorize",), ("release",), ("exhausted",)]
    ms2.extract.assert_not_awaited()


@pytest.mark.parametrize(
    ("ms2_outcome", "expected_state", "write_method"),
    [
        ("success", CircuitBreakerState.CLOSED, "complete_processing"),
        ("eligible-failure", CircuitBreakerState.OPEN, "schedule_transient_retry"),
    ],
)
@pytest.mark.asyncio
async def test_document_persistence_failure_does_not_rewrite_ms2_breaker_outcome(
    monkeypatch, ms2_outcome, expected_state, write_method
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        processing_cycle_started_at=now - timedelta(minutes=1)
    )
    repository, gridfs, ms2 = _dependencies()
    error = DatabaseUnavailableError("ambiguous result write")
    getattr(repository, write_method).side_effect = error
    if ms2_outcome == "eligible-failure":
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)

    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0
    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    assert raised.value is error
    assert breaker.state is expected_state
    getattr(repository, write_method).assert_awaited_once()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_primary_authorization_exception_is_not_replaced_by_release_exception(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    primary_error = DatabaseUnavailableError("attempt authorization uncertain")
    cleanup_error = RuntimeError("unexpected local cleanup failure")
    release_called = False
    repository.record_ms2_attempt.side_effect = primary_error
    clock = _FakeMonotonicClock()
    breaker = _open_breaker(clock)
    clock.value = 30.0

    def failing_release(permit):
        nonlocal release_called
        release_called = True
        CircuitBreaker.release(breaker, permit)
        raise cleanup_error

    breaker.release = failing_release

    with pytest.raises(DatabaseUnavailableError) as raised:
        await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
            circuit_breaker_busy_retry_seconds=1.0,
        )

    assert raised.value is primary_error
    assert release_called
    ms2.extract.assert_not_awaited()


@pytest.mark.asyncio
async def test_external_cancellation_during_http_propagates_and_skips_persistence(
    monkeypatch,
):
    processor = _load_processor()
    from src.worker.heartbeat import run_with_heartbeat

    http_started = asyncio.Event()
    http_cancelled = asyncio.Event()
    document = _document()
    repository, gridfs, ms2 = _dependencies()

    async def blocked_extract(*_args):
        http_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            http_cancelled.set()
            raise

    ms2.extract.side_effect = blocked_extract

    async def fast_heartbeat(
        snapshot,
        *,
        processing_repository,
        operation,
    ):
        return await run_with_heartbeat(
            snapshot,
            processing_repository=processing_repository,
            operation=operation,
            heartbeat_interval_seconds=0.001,
        )

    monkeypatch.setattr(processor, "run_with_heartbeat", fast_heartbeat)
    monkeypatch.setattr(
        processor,
        "read_claimed_pdf",
        AsyncMock(return_value=b"%PDF-test"),
    )
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(http_started.wait(), timeout=1.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert http_cancelled.is_set()
    repository.record_ms2_attempt.assert_awaited_once()
    repository.complete_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("transition", "expected"),
    [
        ("complete", "COMPLETED"),
        ("fail", "FAILED_PERMANENT"),
        ("retry", "RETRY_SCHEDULED"),
        ("breaker", "CIRCUIT_BREAKER_RELEASED"),
    ],
)
@pytest.mark.asyncio
async def test_inflight_rejected_renewal_does_not_cancel_transition_ack(
    monkeypatch,
    transition,
    expected,
):
    processor = _load_processor()
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    if transition == "retry":
        _freeze_retry_clock(monkeypatch, processor, now)
        document = _document(
            attempt_count=1,
            processing_cycle_started_at=now - timedelta(minutes=1),
        )
    else:
        document = _document(attempt_count=1)
    repository, gridfs, ms2 = _dependencies()
    breaker = CircuitBreaker()
    allow_operation_to_start = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_finish = asyncio.Event()
    write_started = asyncio.Event()
    allow_write_to_finish = asyncio.Event()
    write_cancelled = asyncio.Event()
    renewals = 0

    transition_methods = {
        "complete": "complete_processing",
        "fail": "fail_processing",
        "retry": "schedule_transient_retry",
        "breaker": "release_for_circuit_open",
    }
    transition_method = getattr(repository, transition_methods[transition])

    async def delayed_ack(*_args, **_kwargs):
        write_started.set()
        try:
            await allow_write_to_finish.wait()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise
        return True

    transition_method.side_effect = delayed_ack
    if transition == "fail":
        ms2.extract.side_effect = MS2HTTPError(422, "permanent_input", None)
    elif transition == "retry":
        repository.record_ms2_attempt.return_value = 2
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)
    elif transition == "breaker":
        breaker = _open_breaker(_FakeMonotonicClock())

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_finish.wait()
        return False

    repository.renew_processing_lease.side_effect = renew
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
    )
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=breaker,
        )
    )
    try:
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        await asyncio.wait_for(write_started.wait(), timeout=1.0)
        allow_renewal_to_finish.set()
        allow_write_to_finish.set()
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_operation_to_start.set()
        allow_renewal_to_finish.set()
        allow_write_to_finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is getattr(processor.ProcessingResult, expected)
    assert not write_cancelled.is_set()
    assert renewals == 2
    transition_method.assert_awaited_once()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.parametrize(
    ("transition", "failure", "renewal_outcome"),
    [
        ("retry", "rejected", "false"),
        ("retry", "expired", "false"),
        ("breaker", "rejected", "false"),
        ("breaker", "expired", "false"),
        ("retry", "rejected", "connectivity_error"),
        ("retry", "expired", "connectivity_error"),
        ("breaker", "rejected", "connectivity_error"),
        ("breaker", "expired", "connectivity_error"),
    ],
)
@pytest.mark.asyncio
async def test_pending_renewal_rejection_blocks_transition_fallback(
    monkeypatch,
    transition,
    failure,
    renewal_outcome,
):
    from src.repository.processing_repository import RetryTimestampExpiredError

    processor = _load_processor()
    now = datetime(2026, 11, 28, 12, 0, 0, tzinfo=timezone.utc)
    _freeze_retry_clock(monkeypatch, processor, now)
    document = _document(
        attempt_count=1,
        processing_cycle_started_at=now - timedelta(minutes=1),
    )
    repository, gridfs, ms2 = _dependencies()
    allow_operation_to_start = asyncio.Event()
    transition_started = asyncio.Event()
    allow_transition_to_resolve = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_finish = asyncio.Event()
    renewals = 0

    if transition == "retry":
        ms2.extract.side_effect = MS2HTTPError(503, "transient", None)
        repository.record_ms2_attempt.return_value = 2
        transition_method = repository.schedule_transient_retry
    else:
        breaker = _open_breaker(_FakeMonotonicClock())
        transition_method = repository.release_for_circuit_open

    async def rejected_or_expired(*_args, **_kwargs):
        transition_started.set()
        await allow_transition_to_resolve.wait()
        if failure == "expired":
            raise RetryTimestampExpiredError("stale test schedule")
        return False

    transition_method.side_effect = rejected_or_expired

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_finish.wait()
        if renewal_outcome == "connectivity_error":
            raise DatabaseUnavailableError("deferred renewal connectivity error")
        return False

    repository.renew_processing_lease.side_effect = renew
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
    )
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=(
                breaker if transition == "breaker" else CircuitBreaker()
            ),
        )
    )
    try:
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        await asyncio.wait_for(transition_started.wait(), timeout=1.0)
        allow_renewal_to_finish.set()
        allow_transition_to_resolve.set()
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_operation_to_start.set()
        allow_renewal_to_finish.set()
        allow_transition_to_resolve.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    transition_method.assert_awaited_once()
    repository.fail_exhausted_processing.assert_not_awaited()
    for method_name in (
        "complete_processing",
        "fail_processing",
        "schedule_transient_retry",
        "release_for_circuit_open",
    ):
        method = getattr(repository, method_name)
        if method is not transition_method:
            method.assert_not_awaited()
    assert renewals == 2


@pytest.mark.asyncio
async def test_ambiguous_transition_and_rejected_renewal_remain_unconfirmed_once(
    monkeypatch,
):
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    allow_operation_to_start = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_finish = asyncio.Event()
    write_started = asyncio.Event()
    allow_ambiguous_write_to_finish = asyncio.Event()
    renewals = 0
    write_error = _ambiguous_database_error()

    async def ambiguous_write(*_args):
        write_started.set()
        await allow_ambiguous_write_to_finish.wait()
        raise write_error

    repository.complete_processing.side_effect = ambiguous_write
    repository.observe_transition_state.return_value = None

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_finish.wait()
        return False

    repository.renew_processing_lease.side_effect = renew
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
    )
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        await asyncio.wait_for(write_started.wait(), timeout=1.0)
        allow_renewal_to_finish.set()
        allow_ambiguous_write_to_finish.set()
        outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_operation_to_start.set()
        allow_renewal_to_finish.set()
        allow_ambiguous_write_to_finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_awaited_once()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()
    assert renewals == 2


@pytest.mark.asyncio
async def test_connectivity_error_during_transition_is_deferred_for_ack(
    monkeypatch,
    caplog,
):
    processor = _load_processor()
    _run_with_fast_heartbeat(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    ms2_started = asyncio.Event()
    allow_ms2_to_finish = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_fail = asyncio.Event()
    write_started = asyncio.Event()
    allow_write_to_finish = asyncio.Event()
    write_cancelled = asyncio.Event()
    heartbeat_error = DatabaseUnavailableError("secret connection detail")
    diagnostic_recorded, root_logger, diagnostic_handler = (
        _listen_for_heartbeat_diagnostic()
    )
    renewals = 0

    async def delayed_extract(*_args):
        ms2_started.set()
        await allow_ms2_to_finish.wait()
        return SimpleNamespace(content="extracted text", page_count=2)

    ms2.extract.side_effect = delayed_extract

    async def delayed_ack(*_args):
        write_started.set()
        try:
            await allow_write_to_finish.wait()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise
        return True

    repository.complete_processing.side_effect = delayed_ack

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_fail.wait()
        raise heartbeat_error

    repository.renew_processing_lease.side_effect = renew
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        with caplog.at_level(logging.WARNING, logger=processor.__name__):
            await asyncio.wait_for(ms2_started.wait(), timeout=1.0)
            await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
            allow_ms2_to_finish.set()
            await asyncio.wait_for(write_started.wait(), timeout=1.0)
            allow_renewal_to_fail.set()
            # The supervisor's sanitized diagnostic is the synchronization
            # point: it proves the renewal error was registered before release.
            await _wait_for_diagnostic_before_cancellation(
                diagnostic_recorded,
                write_cancelled,
            )
            allow_write_to_finish.set()
            outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_ms2_to_finish.set()
        allow_renewal_to_fail.set()
        allow_write_to_finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        root_logger.removeHandler(diagnostic_handler)

    assert outcome is processor.ProcessingResult.COMPLETED
    assert not write_cancelled.is_set()
    assert renewals == 2
    assert "secret connection detail" not in caplog.text
    assert any("heartbeat" in record.getMessage().lower() for record in caplog.records)


@pytest.mark.asyncio
async def test_csot_renewal_timeout_during_transition_is_deferred_for_ack(
    monkeypatch,
    caplog,
):
    class _CSOTTimeoutError(PyMongoError):
        @property
        def timeout(self):
            return True

    processor = _load_processor()
    _run_with_fast_heartbeat(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    ms2_started = asyncio.Event()
    allow_ms2_to_finish = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_fail = asyncio.Event()
    write_started = asyncio.Event()
    allow_write_to_finish = asyncio.Event()
    write_cancelled = asyncio.Event()
    timeout_error = _CSOTTimeoutError("secret CSOT diagnostic detail")
    diagnostic_recorded, root_logger, diagnostic_handler = (
        _listen_for_heartbeat_diagnostic()
    )
    renewals = 0

    async def delayed_extract(*_args):
        ms2_started.set()
        await allow_ms2_to_finish.wait()
        return SimpleNamespace(content="extracted text", page_count=2)

    ms2.extract.side_effect = delayed_extract

    async def delayed_ack(*_args):
        write_started.set()
        try:
            await allow_write_to_finish.wait()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise
        return True

    repository.complete_processing.side_effect = delayed_ack

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_fail.wait()
        raise timeout_error

    repository.renew_processing_lease.side_effect = renew
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(ms2_started.wait(), timeout=1.0)
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_ms2_to_finish.set()
        await asyncio.wait_for(write_started.wait(), timeout=1.0)
        allow_renewal_to_fail.set()
        with caplog.at_level(logging.WARNING, logger=processor.__name__):
            await _wait_for_diagnostic_before_cancellation(
                diagnostic_recorded,
                write_cancelled,
            )
            allow_write_to_finish.set()
            outcome = await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_ms2_to_finish.set()
        allow_renewal_to_fail.set()
        allow_write_to_finish.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        root_logger.removeHandler(diagnostic_handler)

    assert outcome is processor.ProcessingResult.COMPLETED
    assert not write_cancelled.is_set()
    assert renewals == 2
    assert "secret CSOT diagnostic detail" not in caplog.text
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()


@pytest.mark.asyncio
async def test_deferred_heartbeat_error_does_not_replace_write_exception(
    monkeypatch,
    caplog,
):
    processor = _load_processor()
    _run_with_fast_heartbeat(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    ms2_started = asyncio.Event()
    allow_ms2_to_finish = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_fail = asyncio.Event()
    write_started = asyncio.Event()
    allow_write_to_fail = asyncio.Event()
    write_cancelled = asyncio.Event()
    write_error = ValueError("primary transition failure")
    heartbeat_error = DatabaseUnavailableError("secondary heartbeat failure")
    diagnostic_recorded, root_logger, diagnostic_handler = (
        _listen_for_heartbeat_diagnostic()
    )
    renewals = 0

    async def delayed_extract(*_args):
        ms2_started.set()
        await allow_ms2_to_finish.wait()
        return SimpleNamespace(content="extracted text", page_count=2)

    ms2.extract.side_effect = delayed_extract

    async def failed_write(*_args):
        write_started.set()
        try:
            await allow_write_to_fail.wait()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise
        raise write_error

    repository.complete_processing.side_effect = failed_write

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_fail.wait()
        raise heartbeat_error

    repository.renew_processing_lease.side_effect = renew
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        with caplog.at_level(logging.WARNING, logger=processor.__name__):
            await asyncio.wait_for(ms2_started.wait(), timeout=1.0)
            await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
            allow_ms2_to_finish.set()
            await asyncio.wait_for(write_started.wait(), timeout=1.0)
            allow_renewal_to_fail.set()
            await _wait_for_diagnostic_before_cancellation(
                diagnostic_recorded,
                write_cancelled,
            )
            allow_write_to_fail.set()
            with pytest.raises(ValueError) as raised:
                await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_ms2_to_finish.set()
        allow_renewal_to_fail.set()
        allow_write_to_fail.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        root_logger.removeHandler(diagnostic_handler)

    assert raised.value is write_error
    assert not write_cancelled.is_set()
    assert str(heartbeat_error) not in caplog.text
    assert any("heartbeat" in record.getMessage().lower() for record in caplog.records)
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.parametrize(
    "heartbeat_error",
    [
        RuntimeError("internal heartbeat defect"),
        OperationFailure("unclassifiable Mongo command failure", 2),
    ],
    ids=["internal-error", "unclassified-pymongo-error"],
)
@pytest.mark.asyncio
async def test_unexpected_heartbeat_error_during_transition_remains_fatal(
    monkeypatch,
    heartbeat_error,
):
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    allow_operation_to_start = asyncio.Event()
    renewal_started = asyncio.Event()
    allow_renewal_to_fail = asyncio.Event()
    write_started = asyncio.Event()
    write_cancelled = asyncio.Event()
    heartbeat_error_seen = asyncio.Event()
    renewals = 0

    async def blocked_write(*_args):
        write_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            write_cancelled.set()
            raise

    repository.complete_processing.side_effect = blocked_write

    async def renew(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        await allow_renewal_to_fail.wait()
        heartbeat_error_seen.set()
        raise heartbeat_error

    repository.renew_processing_lease.side_effect = renew
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
    )
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        await asyncio.wait_for(write_started.wait(), timeout=1.0)
        allow_renewal_to_fail.set()
        await asyncio.wait_for(heartbeat_error_seen.wait(), timeout=1.0)
        with pytest.raises(type(heartbeat_error)) as raised:
            await asyncio.wait_for(task, timeout=1.0)
    finally:
        allow_operation_to_start.set()
        allow_renewal_to_fail.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert raised.value is heartbeat_error
    assert write_cancelled.is_set()
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()


@pytest.mark.parametrize("phase", ["write", "observation", "renewal_wait"])
@pytest.mark.asyncio
async def test_external_cancellation_during_transition_cleans_local_tasks(
    monkeypatch,
    phase,
):
    processor = _load_processor()
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    allow_operation_to_start = asyncio.Event()
    write_started = asyncio.Event()
    write_returned = asyncio.Event()
    observation_started = asyncio.Event()
    renewal_started = asyncio.Event()
    renewal_cancelled = asyncio.Event()
    transition_cancelled = asyncio.Event()
    transition_waiting_for_renewal = asyncio.Event()
    renewals = 0

    async def blocked_renewal(*_args):
        nonlocal renewals
        renewals += 1
        if renewals == 1:
            return True
        renewal_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            renewal_cancelled.set()
            raise

    async def transition_write(*_args):
        write_started.set()
        if phase == "renewal_wait":
            write_returned.set()
            return True
        try:
            if phase == "observation":
                raise _ambiguous_database_error()
            await asyncio.Future()
        except asyncio.CancelledError:
            transition_cancelled.set()
            raise

    async def blocked_observation(*_args, **_kwargs):
        observation_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            transition_cancelled.set()
            raise

    repository.renew_processing_lease.side_effect = blocked_renewal
    repository.complete_processing.side_effect = transition_write
    repository.observe_transition_state.side_effect = blocked_observation
    _run_with_fast_heartbeat(
        monkeypatch,
        processor,
        operation_gate=allow_operation_to_start,
        transition_waiting=transition_waiting_for_renewal,
    )
    preexisting_tasks = asyncio.all_tasks()
    task = asyncio.create_task(
        _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
    )
    try:
        await asyncio.wait_for(renewal_started.wait(), timeout=1.0)
        allow_operation_to_start.set()
        target_event = {
            "write": write_started,
            "observation": observation_started,
            "renewal_wait": transition_waiting_for_renewal,
        }[phase]
        await asyncio.wait_for(target_event.wait(), timeout=1.0)
        if phase == "renewal_wait":
            assert write_returned.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1.0)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert renewal_cancelled.is_set()
    if phase in {"write", "observation"}:
        assert transition_cancelled.is_set()
    repository.complete_processing.assert_awaited_once()
    repository.fail_processing.assert_not_awaited()
    repository.fail_exhausted_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
    repository.release_for_circuit_open.assert_not_awaited()
    assert renewals == 2
    pending_local_tasks = {
        pending
        for pending in asyncio.all_tasks()
        if pending is not asyncio.current_task()
        and pending not in preexisting_tasks
        and not pending.done()
    }
    assert not pending_local_tasks
    if phase == "observation":
        repository.observe_transition_state.assert_awaited_once()
    else:
        repository.observe_transition_state.assert_not_awaited()


@pytest.mark.asyncio
async def test_transition_and_renewal_use_independent_csot_deadlines(monkeypatch):
    from src.worker import heartbeat

    processor = _load_processor()
    _run_with_fast_heartbeat(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    active_deadlines = []
    entered_deadlines = []
    renew_deadlines = []
    write_deadlines = []
    observation_deadlines = []
    client_deadlines = []
    real_asyncio_timeout = asyncio.timeout

    class _TimeoutContext:
        def __init__(self, seconds):
            self.seconds = seconds

        def __enter__(self):
            entered_deadlines.append(self.seconds)
            active_deadlines.append(self.seconds)
            return self

        def __exit__(self, *_args):
            assert active_deadlines.pop() == self.seconds
            return False

    def tracked_csot_timeout(seconds):
        return _TimeoutContext(seconds)

    def tracked_client_timeout(seconds):
        client_deadlines.append(seconds)
        return real_asyncio_timeout(seconds)

    monkeypatch.setattr(heartbeat, "pymongo_timeout", tracked_csot_timeout)
    monkeypatch.setattr(processor, "pymongo_timeout", tracked_csot_timeout)
    monkeypatch.setattr(asyncio, "timeout", tracked_client_timeout)

    async def renew(*_args):
        renew_deadlines.append(tuple(active_deadlines))
        return True

    async def ambiguous_write(*_args):
        write_deadlines.append(tuple(active_deadlines))
        raise NetworkTimeout("CSOT-like write timeout")

    async def observe(*_args, **_kwargs):
        observation_deadlines.append(tuple(active_deadlines))
        return None

    repository.renew_processing_lease.side_effect = renew
    repository.complete_processing.side_effect = ambiguous_write
    repository.observe_transition_state.side_effect = observe
    outcome = await _process(
        processor,
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    assert renew_deadlines and all(deadline == (5.0,) for deadline in renew_deadlines)
    assert write_deadlines == [(5.0,)]
    assert observation_deadlines == [(0.25,)]
    assert entered_deadlines.count(5.0) == len(renew_deadlines) + 1
    assert entered_deadlines.count(0.25) == 1
    assert client_deadlines == [0.25]
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_awaited_once()


@pytest.mark.parametrize("timeout_flag", [True, False])
@pytest.mark.asyncio
async def test_pyMongo_error_timeout_flag_is_not_classified_broadly(
    monkeypatch,
    timeout_flag,
):
    class _FlaggedPyMongoError(PyMongoError):
        @property
        def timeout(self):
            return timeout_flag

    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = _FlaggedPyMongoError("controlled timeout flag")
    repository.complete_processing.side_effect = error

    if timeout_flag:
        outcome = await _process(
            processor,
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
        )
        assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
        repository.observe_transition_state.assert_awaited_once()
    else:
        with pytest.raises(_FlaggedPyMongoError) as raised:
            await _process(
                processor,
                document,
                processing_repository=repository,
                gridfs_repository=gridfs,
                ms2_client=ms2,
            )
        assert raised.value is error
        repository.observe_transition_state.assert_not_awaited()

    repository.complete_processing.assert_awaited_once()


@pytest.mark.asyncio
async def test_transition_coordination_is_independent_per_acquisition(monkeypatch):
    processor = _load_processor()
    _run_with_fast_heartbeat(monkeypatch, processor)
    first_document = _document()
    second_document = _document()
    first_repository, first_gridfs, first_ms2 = _dependencies()
    second_repository, second_gridfs, second_ms2 = _dependencies()
    first_write_started = asyncio.Event()
    allow_first_write = asyncio.Event()
    second_http_started = asyncio.Event()
    second_http_cancelled = asyncio.Event()
    second_periodic_renewal = asyncio.Event()
    second_renewals = 0

    async def first_delayed_ack(*_args):
        first_write_started.set()
        await allow_first_write.wait()
        return True

    first_repository.complete_processing.side_effect = first_delayed_ack

    async def second_renew(*_args):
        nonlocal second_renewals
        second_renewals += 1
        if second_renewals >= 2:
            second_periodic_renewal.set()
        return True

    async def blocked_http(*_args):
        second_http_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            second_http_cancelled.set()
            raise

    second_repository.renew_processing_lease.side_effect = second_renew
    second_ms2.extract.side_effect = blocked_http
    first_task = asyncio.create_task(
        _process(
            processor,
            first_document,
            processing_repository=first_repository,
            gridfs_repository=first_gridfs,
            ms2_client=first_ms2,
        )
    )
    second_task = None
    try:
        await asyncio.wait_for(first_write_started.wait(), timeout=1.0)
        second_task = asyncio.create_task(
            _process(
                processor,
                second_document,
                processing_repository=second_repository,
                gridfs_repository=second_gridfs,
                ms2_client=second_ms2,
            )
        )
        await asyncio.wait_for(second_http_started.wait(), timeout=1.0)
        await asyncio.wait_for(second_periodic_renewal.wait(), timeout=1.0)
        second_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(second_task, timeout=1.0)
        allow_first_write.set()
        first_outcome = await asyncio.wait_for(first_task, timeout=1.0)
    finally:
        allow_first_write.set()
        for task in (first_task, second_task):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (first_task, second_task) if task is not None),
            return_exceptions=True,
        )

    assert first_outcome is processor.ProcessingResult.COMPLETED
    assert second_http_cancelled.is_set()
    assert second_renewals >= 2
    first_repository.complete_processing.assert_awaited_once()
    second_repository.complete_processing.assert_not_awaited()


@pytest.mark.asyncio
async def test_unconfirmed_result_without_connectivity_failure_does_not_signal_outage(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    repository.complete_processing.return_value = False
    database_unavailable = asyncio.Event()

    outcome = await processor.process_claimed_document(
        document,
        processing_repository=repository,
        gridfs_repository=gridfs,
        ms2_client=ms2,
        circuit_breaker=CircuitBreaker(),
        circuit_breaker_busy_retry_seconds=1.0,
        database_unavailable_event=database_unavailable,
    )

    assert outcome is processor.ProcessingResult.RESULT_NOT_CONFIRMED
    assert database_unavailable.is_set() is False
    repository.complete_processing.assert_awaited_once()
    repository.observe_transition_state.assert_not_awaited()


@pytest.mark.asyncio
async def test_ambiguous_attempt_authorization_is_not_replayed_and_signals_outage(
    monkeypatch,
):
    processor = _load_processor()
    _run_inline(monkeypatch, processor)
    document = _document()
    repository, gridfs, ms2 = _dependencies()
    error = _ambiguous_database_error("attempt authorization acknowledgement lost")
    repository.record_ms2_attempt.side_effect = error
    database_unavailable = asyncio.Event()

    with pytest.raises(DatabaseUnavailableError) as raised:
        await processor.process_claimed_document(
            document,
            processing_repository=repository,
            gridfs_repository=gridfs,
            ms2_client=ms2,
            circuit_breaker=CircuitBreaker(),
            circuit_breaker_busy_retry_seconds=1.0,
            database_unavailable_event=database_unavailable,
        )

    assert raised.value is error
    assert database_unavailable.is_set()
    repository.record_ms2_attempt.assert_awaited_once()
    ms2.extract.assert_not_awaited()
    repository.complete_processing.assert_not_awaited()
    repository.schedule_transient_retry.assert_not_awaited()
