from datetime import datetime, timezone

import pytest
from bson import BSON, ObjectId
from bson.errors import InvalidDocument

from src.models.document import DocumentModel, ProcessingCycleHistoryEntry
from src.repository.cycle_history import (
    MAX_EMBEDDED_DOCUMENT_BYTES,
    ProcessingCycleHistoryTooLargeError,
    append_processing_cycle_history,
    build_processing_cycle_history_entry,
    serialize_processing_cycle_history_entry,
)


def test_history_model_is_optional_and_preserves_bson_types():
    created_at = datetime(2026, 2, 3, 4, 5, 6, 789000, tzinfo=timezone.utc)
    document = DocumentModel(filename="legacy.pdf", checksum="a" * 64, size_bytes=4)
    assert document.processing_cycle_history == []

    entry = ProcessingCycleHistoryEntry(
        processing_cycle_id="cycle-1",
        status="failed",
        attempt_count=2,
        last_attempt_at=created_at,
        correlation_id="reception-1",
    )
    serialized = serialize_processing_cycle_history_entry(entry)
    encoded = BSON.encode({"history": [serialized], "file_id": ObjectId()})
    decoded = BSON(encoded).decode()

    assert decoded["history"][0]["last_attempt_at"] == created_at.replace(
        tzinfo=None
    )
    assert decoded["file_id"].__class__ is ObjectId
    assert (
        "processing_cycle_history"
        not in document.model_dump(exclude_none=True, exclude_unset=True)
    )


def test_build_history_entry_preserves_cycle_data_and_only_existing_correlations():
    started = datetime(2026, 1, 1, tzinfo=timezone.utc)
    attempted = datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc)
    source = {
        "processing_cycle_id": "cycle-old",
        "processing_cycle_started_at": started,
        "status": "failed",
        "attempt_count": 3,
        "last_attempt_at": attempted,
        "last_error": "ms2_timeout",
        "correlation_id": "original-request",
        "processing_correlation_id": "effective-processing",
    }

    entry = build_processing_cycle_history_entry(source)

    assert serialize_processing_cycle_history_entry(entry) == {
        "processing_cycle_id": "cycle-old",
        "status": "failed",
        "processing_cycle_started_at": started,
        "attempt_count": 3,
        "last_attempt_at": attempted,
        "last_error": "ms2_timeout",
        "correlation_id": "original-request",
        "processing_correlation_id": "effective-processing",
    }


def test_legacy_history_does_not_invent_missing_cycle_or_correlation_fields():
    entry = build_processing_cycle_history_entry(
        {"status": "failed", "attempt_count": 1}
    )
    serialized = serialize_processing_cycle_history_entry(entry)
    assert serialized == {"status": "failed", "attempt_count": 1}


def test_append_is_copy_on_write_and_does_not_drop_unknown_legacy_fields():
    legacy = {
        "_id": ObjectId(),
        "filename": "old.pdf",
        "unmodeled_legacy_field": {"keep": True},
    }
    entry = ProcessingCycleHistoryEntry(processing_cycle_id="cycle-1")

    updated = append_processing_cycle_history(legacy, entry)

    assert "processing_cycle_history" not in legacy
    assert updated["unmodeled_legacy_field"] == {"keep": True}
    assert updated["processing_cycle_history"] == [
        {"processing_cycle_id": "cycle-1"}
    ]


def test_append_rejects_document_over_safety_budget_without_mutating_input():
    source = {"payload": "x" * MAX_EMBEDDED_DOCUMENT_BYTES}
    original = dict(source)

    with pytest.raises(ProcessingCycleHistoryTooLargeError):
        append_processing_cycle_history(
            source, ProcessingCycleHistoryEntry(processing_cycle_id="next-cycle")
        )

    assert source == original


def test_append_accepts_document_within_safety_budget_and_preserves_history():
    existing = [{"processing_cycle_id": "cycle-previous", "status": "failed"}]
    source = {
        "processing_cycle_history": existing,
        "payload": "x" * (MAX_EMBEDDED_DOCUMENT_BYTES - 2048),
    }

    updated = append_processing_cycle_history(
        source, ProcessingCycleHistoryEntry(processing_cycle_id="cycle-next")
    )

    assert len(BSON.encode(updated)) <= MAX_EMBEDDED_DOCUMENT_BYTES
    assert updated["processing_cycle_history"] == existing + [
        {"processing_cycle_id": "cycle-next"}
    ]
    assert source["processing_cycle_history"] is existing


def test_append_rejects_bson_unserializable_value_without_mutating_input():
    source = {"legacy_bad_value": object()}

    with pytest.raises(InvalidDocument):
        append_processing_cycle_history(
            source, ProcessingCycleHistoryEntry(processing_cycle_id="next-cycle")
        )

    assert source == {"legacy_bad_value": source["legacy_bad_value"]}
