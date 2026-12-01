"""Fail-closed online inspection tests for completed-original cleanup."""

import asyncio
from datetime import datetime, timezone

import pytest
from bson import ObjectId

from src.maintenance.original_cleanup_scanner import (
    CleanupClassification,
    OriginalCleanupScanner,
)


class Cursor:
    def __init__(self, docs):
        self.docs = docs

    def sort(self, _keys):
        self.docs.sort(key=lambda doc: doc["_id"])
        return self

    def limit(self, amount):
        self.docs = self.docs[:amount]
        return self

    async def to_list(self, length):
        return self.docs[:length]


class Documents:
    def __init__(self, documents):
        self.documents = documents
        self.queries = []

    def find(self, query, projection):
        self.queries.append((query, projection))
        selected = [
            doc
            for doc in self.documents
            if doc.get("status") == "completed"
            and doc.get("original_cleanup_status") == "pending"
            and (
                "$expr" not in query
                or doc["_id"] > query["$expr"]["$gt"][1]["$literal"]
            )
        ]
        return Cursor(selected)


class ProcessingRepository:
    def __init__(self, *, validation=True, failure=None):
        self.validation = validation
        self.failure = failure
        self.validations = []
        self.confirmations = []

    async def validate_original_cleanup_candidate(
        self, document_id, cycle_id, completed_at, file_id
    ):
        self.validations.append((document_id, cycle_id, completed_at, file_id))
        if self.failure:
            raise self.failure
        return self.validation

    async def confirm_original_cleanup(self, *args):
        self.confirmations.append(args)
        raise AssertionError("unsafe online confirmation must remain disabled")


class GridFS:
    def __init__(self, info=None, failure=None):
        self.info = info
        self.failure = failure
        self.stat_calls = []

    async def stat(self, file_id):
        self.stat_calls.append(file_id)
        if self.failure:
            raise self.failure
        return self.info


class CleanupRepository:
    def __init__(self):
        self.deletions = []

    async def delete_and_verify_absent(self, file_id):
        self.deletions.append(file_id)
        raise AssertionError("unsafe online deletion must remain disabled")


def _document(*, doc_id=None, file_id=None, **overrides):
    document = {
        "_id": doc_id or ObjectId(),
        "status": "completed",
        "processing_cycle_id": "cycle-1",
        "completed_at": datetime.now(timezone.utc),
        "file_id": file_id or ObjectId(),
        "original_cleanup_status": "pending",
        "content": "persisted result",
        "page_count": 1,
        "checksum": "a" * 64,
        "size_bytes": 25,
    }
    document.update(overrides)
    return document


def _gridfs_info(document):
    return type(
        "FileInfo",
        (),
        {
            "file_id": document["file_id"],
            "length": document["size_bytes"],
            "metadata": {
                "document_id": str(document["_id"]),
                "checksum": document["checksum"],
            },
        },
    )()


@pytest.mark.asyncio
async def test_valid_completed_original_is_deferred_without_delete_or_confirm():
    document = _document()
    processing = ProcessingRepository()
    gridfs = GridFS(_gridfs_info(document))
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        processing,
        gridfs,
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.DEFERRED_OFFLINE
    assert result.reason == "online_reference_and_writer_exclusion_unproven"
    assert processing.validations == [
        (
            str(document["_id"]),
            document["processing_cycle_id"],
            document["completed_at"],
            document["file_id"],
        )
    ]
    assert gridfs.stat_calls == [document["file_id"]]
    assert cleanup.deletions == []


@pytest.mark.asyncio
async def test_shared_reference_or_changed_identity_is_never_deleted():
    document = _document()
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        ProcessingRepository(validation=False),
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=10,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.AMBIGUOUS
    assert result.reason == "candidate_identity_or_reference_check_failed"
    assert cleanup.deletions == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "expected_reason"),
    [
        ({"content": None}, "processing_result_not_persisted"),
        ({"processing_cycle_id": ""}, "invalid_cleanup_identity"),
        ({"file_id": "invalid"}, "invalid_cleanup_identity"),
    ],
)
async def test_incoherent_completed_candidate_is_preserved(overrides, expected_reason):
    document = _document(**overrides)
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        ProcessingRepository(),
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.AMBIGUOUS
    assert result.reason == expected_reason
    assert cleanup.deletions == []


@pytest.mark.asyncio
async def test_gridfs_missing_or_mismatched_file_is_ambiguous_and_preserved():
    document = _document()
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        ProcessingRepository(),
        GridFS(info=None),
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.AMBIGUOUS
    assert result.reason == "gridfs_original_missing_or_identity_mismatch"
    assert cleanup.deletions == []


@pytest.mark.asyncio
async def test_database_errors_are_retryable_and_never_trigger_compensation():
    document = _document()
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        ProcessingRepository(failure=RuntimeError("Mongo unavailable")),
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.RETRYABLE
    assert cleanup.deletions == []


@pytest.mark.asyncio
async def test_gridfs_errors_are_retryable_without_deletion():
    document = _document()
    cleanup = CleanupRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        ProcessingRepository(),
        GridFS(failure=RuntimeError("GridFS unavailable")),
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.RETRYABLE
    assert result.reason == "gridfs_inspection_failed"
    assert cleanup.deletions == []


@pytest.mark.asyncio
async def test_interruption_and_restart_are_idempotent_and_never_confirm():
    document = _document()
    documents = Documents([document])
    processing = ProcessingRepository()
    cleanup = CleanupRepository()
    gridfs = GridFS(_gridfs_info(document))

    first_process = OriginalCleanupScanner(
        documents,
        processing,
        gridfs,
        cleanup,
        batch_size=1,
    )
    first = (await first_process.scan_batch())[0]
    # Simulate a process restart: durable state remains pending and a fresh
    # scanner must revalidate it without repeating a destructive operation.
    restarted_process = OriginalCleanupScanner(
        documents,
        processing,
        gridfs,
        cleanup,
        batch_size=1,
    )
    second = (await restarted_process.scan_batch())[0]

    assert first == second
    assert document["status"] == "completed"
    assert document["original_cleanup_status"] == "pending"
    assert cleanup.deletions == []
    assert processing.confirmations == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_mode", ["partial_delete", "ambiguous_confirmation"])
async def test_ambiguous_physical_or_confirmation_outcomes_stay_unattempted(
    failure_mode,
):
    document = _document()
    processing = ProcessingRepository()
    cleanup = CleanupRepository()
    physical_file_exists = True

    async def partial_delete(file_id):
        nonlocal physical_file_exists
        assert file_id == document["file_id"]
        physical_file_exists = False
        raise TimeoutError("delete acknowledgement lost")

    cleanup.delete_and_verify_absent = partial_delete

    async def ambiguous_confirm(*args):
        processing.confirmations.append(args)
        raise TimeoutError("confirmation acknowledgement lost")

    processing.confirm_original_cleanup = ambiguous_confirm
    scanner = OriginalCleanupScanner(
        Documents([document]),
        processing,
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=1,
    )

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.DEFERRED_OFFLINE
    assert physical_file_exists is True
    assert processing.confirmations == []


@pytest.mark.asyncio
async def test_cancellation_during_validation_propagates_without_mutation():
    document = _document()
    cleanup = CleanupRepository()
    processing = ProcessingRepository()

    async def interrupted(*_args):
        raise asyncio.CancelledError

    processing.validate_original_cleanup_candidate = interrupted
    scanner = OriginalCleanupScanner(
        Documents([document]),
        processing,
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=1,
    )

    with pytest.raises(asyncio.CancelledError):
        await scanner.scan_batch()
    assert cleanup.deletions == []
    assert processing.confirmations == []


@pytest.mark.asyncio
async def test_batches_are_bounded_deterministic_and_fair_by_keyset_wrap():
    documents = [_document() for _ in range(5)]
    documents.sort(key=lambda doc: doc["_id"])
    gridfs = GridFS()
    scanner = OriginalCleanupScanner(
        Documents(documents),
        ProcessingRepository(),
        gridfs,
        CleanupRepository(),
        batch_size=2,
    )
    # Invalid/missing GridFS is sufficient here; selection stays read-only.
    first = await scanner.scan_batch()
    second = await scanner.scan_batch()
    third = await scanner.scan_batch()

    assert [r.document_ref for r in first + second + third] == [
        scanner.document_ref(doc["_id"]) for doc in documents
    ]


@pytest.mark.asyncio
async def test_racing_reference_after_point_in_time_check_still_cannot_delete():
    document = _document()
    cleanup = CleanupRepository()
    processing = ProcessingRepository()
    scanner = OriginalCleanupScanner(
        Documents([document]),
        processing,
        GridFS(_gridfs_info(document)),
        cleanup,
        batch_size=1,
    )
    # Simulate another document acquiring this file_id immediately after the
    # repository's point-in-time query returns no reference.
    async def validate_then_reference_races(*_args):
        return True

    processing.validate_original_cleanup_candidate = validate_then_reference_races

    result = (await scanner.scan_batch())[0]

    assert result.classification is CleanupClassification.DEFERRED_OFFLINE
    assert cleanup.deletions == []
    assert processing.confirmations == []
