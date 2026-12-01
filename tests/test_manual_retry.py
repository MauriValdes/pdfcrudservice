from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import pytest
from bson import Int64, ObjectId
from pymongo.errors import AutoReconnect

from src.repository.cycle_history import MAX_EMBEDDED_DOCUMENT_BYTES
from src.repository import processing_repository as processing_repository_module
from src.repository.processing_repository import (
    ManualRetryAcknowledgement,
    ManualRetryResolution,
    ProcessingRepository,
)


NOW = datetime(2026, 3, 4, 5, 6, 7, 123000, tzinfo=timezone.utc)
ADMIN_CORRELATION = "admin-request-123"
PDF = b"%PDF-1.7 test fixture"


def _failed_document(**overrides):
    fields = {
        "_id": ObjectId(),
        "status": "failed",
        "processing_cycle_id": "old-cycle-id",
        "processing_cycle_started_at": NOW - timedelta(minutes=10),
        "attempt_count": 5,
        "last_attempt_at": NOW - timedelta(minutes=1),
        "last_error": "attempts_exhausted",
        "failed_at": NOW - timedelta(seconds=30),
        "correlation_id": "original-reception",
        "processing_correlation_id": "old-processing-correlation",
        "checksum": hashlib.sha256(PDF).hexdigest(),
        "size_bytes": len(PDF),
        "file_id": ObjectId(),
        "fencing_token": "old-fence",
        "worker_id": "old-worker",
        "error_message": "failed publicly",
        "created_at": NOW - timedelta(days=1),
        "updated_at": NOW - timedelta(seconds=30),
    }
    fields.update(overrides)
    return fields


def _repository(document=None, *, gridfs_data=PDF):
    collection = MagicMock()
    collection.find_one = AsyncMock(return_value=document)
    collection.update_one = AsyncMock(
        return_value=SimpleNamespace(matched_count=1)
    )
    db = MagicMock()
    db.__getitem__.return_value = collection
    gridfs = SimpleNamespace(read=AsyncMock(return_value=gridfs_data))
    return ProcessingRepository(db), collection, gridfs


@pytest.fixture
def fixed_clock(monkeypatch):
    class FrozenDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return NOW

    monkeypatch.setattr(
        "src.repository.processing_repository.datetime", FrozenDateTime
    )


@pytest.mark.asyncio
async def test_manual_retry_atomically_appends_history_and_starts_new_cycle(fixed_clock):
    previous = _failed_document()
    original = deepcopy(previous)
    repository, collection, gridfs = _repository(previous)

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert isinstance(result, ManualRetryAcknowledgement)
    assert result.resolution is ManualRetryResolution.ACKNOWLEDGED
    gridfs.read.assert_awaited_once_with(previous["file_id"])
    collection.update_one.assert_awaited_once()
    query, update = collection.update_one.call_args.args
    assert query["_id"] == previous["_id"]
    assert query["$expr"]["$and"]
    assert update["$set"]["status"] == "pending"
    assert update["$set"]["attempt_count"] == 0
    assert update["$set"]["processing_cycle_started_at"] == NOW
    assert update["$set"]["processing_correlation_id"] == ADMIN_CORRELATION
    new_cycle_id = update["$set"]["processing_cycle_id"]
    assert result.processing_cycle_id == new_cycle_id
    UUID(new_cycle_id)
    assert new_cycle_id != previous["processing_cycle_id"]
    history = update["$set"]["processing_cycle_history"]
    assert history[0]["processing_cycle_id"] == "old-cycle-id"
    assert history[0]["correlation_id"] == "original-reception"
    assert history[0]["processing_correlation_id"] == "old-processing-correlation"
    assert history[0]["attempt_count"] == 5
    assert update["$unset"]["worker_id"] == ""
    assert update["$unset"]["lease_until"] == ""
    assert update["$set"]["fencing_token"] != previous["fencing_token"]
    assert "correlation_id" not in update["$set"]
    assert previous == original


@pytest.mark.asyncio
async def test_new_cycle_timestamp_is_captured_after_original_integrity_check(monkeypatch):
    previous = _failed_document()
    before_pdf_check = NOW
    after_pdf_check = NOW + timedelta(seconds=7, microseconds=456)
    expected_start = after_pdf_check.replace(microsecond=123000)
    clock = SimpleNamespace(current=before_pdf_check)

    class AdvancingDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return clock.current

    monkeypatch.setattr(
        "src.repository.processing_repository.datetime", AdvancingDateTime
    )
    repository, collection, gridfs = _repository(previous)

    async def verify_pdf(file_id):
        assert file_id == previous["file_id"]
        clock.current = after_pdf_check
        return PDF

    gridfs.read.side_effect = verify_pdf

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert isinstance(result, ManualRetryAcknowledgement)
    update = collection.update_one.call_args.args[1]
    assert update["$set"]["processing_cycle_started_at"] == expected_start


@pytest.mark.asyncio
async def test_manual_retry_accepts_bson_int64_operational_counters(fixed_clock):
    previous = _failed_document(attempt_count=Int64(5), size_bytes=Int64(len(PDF)))
    repository, collection, gridfs = _repository(previous)

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert isinstance(result, ManualRetryAcknowledgement)
    collection.update_one.assert_awaited_once()


@pytest.mark.asyncio
async def test_manual_retry_accepts_retryable_window_exhaustion_without_attempts(
    fixed_clock,
):
    previous = _failed_document(
        attempt_count=0,
        last_attempt_at=None,
        last_error="cycle_window_exhausted",
    )
    repository, collection, gridfs = _repository(previous)

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )
    assert isinstance(result, ManualRetryAcknowledgement)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"status": "pending"},
        {"last_error": "pdf_unprocessable"},
        {"last_error": "ms2_http_401"},
        {"attempt_count": 4},
        {"lease_until": NOW + timedelta(seconds=10)},
        {"original_cleanup_status": "pending"},
        {"original_cleanup_status": "completed"},
        {"original_deleted_at": NOW},
        {"processing_cycle_id": None},
        {"processing_cycle_started_at": None},
    ],
)
async def test_manual_retry_rejects_ineligible_document_before_pdf_read(
    overrides, fixed_clock
):
    previous = _failed_document(**overrides)
    repository, collection, gridfs = _repository(previous)

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert result is ManualRetryResolution.GUARD_REJECTED
    gridfs.read.assert_not_awaited()
    collection.update_one.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_data", [None, b"corrupt"])
async def test_manual_retry_rejects_absent_or_corrupt_pdf_without_mutation(bad_data):
    previous = _failed_document()
    repository, collection, gridfs = _repository(previous, gridfs_data=bad_data)

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )
    assert result is ManualRetryResolution.GUARD_REJECTED
    collection.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_retry_rejects_invalid_admin_correlation_before_reads():
    previous = _failed_document()
    repository, collection, gridfs = _repository(previous)

    with pytest.raises(ValueError, match="Identificador"):
        await repository.retry_failed_document(
            str(previous["_id"]),
            "not a valid correlation",
            gridfs_repository=gridfs,
        )

    collection.find_one.assert_not_awaited()
    gridfs.read.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_retry_checks_full_transition_bson_size_before_update(fixed_clock):
    previous = _failed_document(
        large_legacy_field="x" * (MAX_EMBEDDED_DOCUMENT_BYTES - 100)
    )
    repository, collection, gridfs = _repository(previous)

    with pytest.raises(ValueError, match="safety budget"):
        await repository.retry_failed_document(
            str(previous["_id"]),
            ADMIN_CORRELATION,
            gridfs_repository=gridfs,
        )
    collection.update_one.assert_not_awaited()


@pytest.mark.asyncio
async def test_ambiguous_manual_retry_reads_back_once_and_never_repeats_write(
    fixed_clock, monkeypatch
):
    observation_timeouts = []
    original_timeout = processing_repository_module.asyncio.timeout

    def record_timeout(seconds):
        observation_timeouts.append(seconds)
        return original_timeout(seconds)

    monkeypatch.setattr(
        processing_repository_module.asyncio, "timeout", record_timeout
    )
    previous = _failed_document()
    repository, collection, gridfs = _repository(previous)
    after = deepcopy(previous)

    async def apply_then_lose_ack(_query, update, **_kwargs):
        after.update(update["$set"])
        for field in update["$unset"]:
            after.pop(field, None)
        raise AutoReconnect("write outcome uncertain")

    collection.update_one.side_effect = apply_then_lose_ack
    collection.find_one.side_effect = [previous, after]

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert result is ManualRetryResolution.OBSERVED_UNCONFIRMED
    assert collection.update_one.await_count == 1
    assert collection.find_one.await_count == 2
    assert collection.find_one.await_args.kwargs["max_time_ms"] == 250
    assert observation_timeouts == [0.25]


@pytest.mark.asyncio
async def test_ambiguous_manual_retry_that_cannot_be_confirmed_is_unknown_without_rewrite(
    fixed_clock,
):
    previous = _failed_document()
    repository, collection, gridfs = _repository(previous)
    collection.update_one.side_effect = AutoReconnect("write outcome uncertain")
    collection.find_one.side_effect = [previous, None]

    result = await repository.retry_failed_document(
        str(previous["_id"]),
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert result is ManualRetryResolution.UNKNOWN
    assert collection.update_one.await_count == 1
    assert collection.find_one.await_count == 2
