import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import uuid

import pytest
import pytest_asyncio
from bson import ObjectId
from pymongo.errors import AutoReconnect

from src.config.config import MONGO_TEST_DATABASE, settings
from src.database.mongodb import MongoDB
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import (
    ManualRetryAcknowledgement,
    ManualRetryResolution,
    ProcessingRepository,
)


PDF_BYTES = b"%PDF-1.7\nmanual-retry-integration\n%%EOF\n"
ADMIN_CORRELATION = "admin-retry-integration"


@pytest_asyncio.fixture
async def retry_context():
    manager = MongoDB.for_testing()
    resources = []
    validated_db = None
    try:
        await manager.connect()
        if (
            manager._testing is not True
            or manager.db is None
            or manager.db.name != MONGO_TEST_DATABASE
        ):
            raise RuntimeError("Manual retry tests require isolated Mongo.")
        validated_db = manager.db
        yield validated_db, resources
    finally:
        try:
            if validated_db is not None:
                if manager._testing is not True or manager.db is not validated_db:
                    raise RuntimeError("Refusing cleanup outside test Mongo.")
                collection = validated_db[settings.mongo_collection]
                gridfs = GridFSRepository(validated_db)
                for document_id, checksum, file_id in reversed(resources):
                    try:
                        await gridfs.delete(file_id)
                    finally:
                        await collection.delete_one(
                            {"_id": document_id, "checksum": checksum}
                        )
        finally:
            await manager.disconnect()


async def _insert_failed_document(db, resources):
    collection = db[settings.mongo_collection]
    gridfs = GridFSRepository(db)
    document_id = ObjectId()
    file_id = ObjectId()
    checksum = hashlib.sha256(PDF_BYTES).hexdigest()
    resources.append((document_id, checksum, file_id))
    await gridfs.save(
        file_id,
        "manual-retry.pdf",
        PDF_BYTES,
        metadata={"checksum": checksum},
    )
    now = datetime.now(timezone.utc).replace(microsecond=0)
    old_cycle = str(uuid.uuid4())
    await collection.insert_one(
        {
            "_id": document_id,
            "filename": "manual-retry.pdf",
            "checksum": checksum,
            "size_bytes": len(PDF_BYTES),
            "file_id": file_id,
            "status": "failed",
            "processing_cycle_id": old_cycle,
            "processing_cycle_started_at": now - timedelta(minutes=10),
            "processing_cycle_history": [],
            "attempt_count": 5,
            "last_attempt_at": now - timedelta(seconds=1),
            "last_error": "attempts_exhausted",
            "failed_at": now,
            "correlation_id": "original-correlation",
            "processing_correlation_id": "old-processing-correlation",
            "worker_id": "old-worker",
            "fencing_token": "old-fence-token",
            "updated_at": now,
            "created_at": now - timedelta(days=1),
        }
    )
    return {
        "document_id": str(document_id),
        "document_object_id": document_id,
        "checksum": checksum,
        "file_id": file_id,
        "old_cycle": old_cycle,
        "old_fencing_token": "old-fence-token",
    }


@pytest.mark.asyncio
async def test_two_concurrent_manual_retries_start_exactly_one_cycle(retry_context):
    db, resources = retry_context
    seeded = await _insert_failed_document(db, resources)
    repository = ProcessingRepository(db)

    outcomes = await asyncio.gather(
        *(
            repository.retry_failed_document(
                seeded["document_id"], ADMIN_CORRELATION
            )
            for _ in range(2)
        )
    )

    assert sum(isinstance(result, ManualRetryAcknowledgement) for result in outcomes) == 1
    assert sum(
        result is ManualRetryResolution.GUARD_REJECTED for result in outcomes
    ) == 1
    acknowledged = next(
        result
        for result in outcomes
        if isinstance(result, ManualRetryAcknowledgement)
    )
    document = await db[settings.mongo_collection].find_one(
        {"_id": seeded["document_object_id"]}
    )
    assert acknowledged.processing_cycle_id == document["processing_cycle_id"]
    assert document["status"] == "pending"
    assert document["attempt_count"] == 0
    assert document["processing_cycle_id"] != seeded["old_cycle"]
    assert document["processing_correlation_id"] == ADMIN_CORRELATION
    assert document["correlation_id"] == "original-correlation"
    assert document["fencing_token"] != seeded["old_fencing_token"]
    assert "worker_id" not in document
    assert "lease_until" not in document
    assert len(document["processing_cycle_history"]) == 1
    assert (
        document["processing_cycle_history"][0]["processing_cycle_id"]
        == seeded["old_cycle"]
    )
    assert await GridFSRepository(db).read(seeded["file_id"]) == PDF_BYTES


@pytest.mark.asyncio
async def test_old_worker_fence_cannot_write_after_manual_retry(retry_context):
    db, resources = retry_context
    seeded = await _insert_failed_document(db, resources)
    repository = ProcessingRepository(db)
    result = await repository.retry_failed_document(
        seeded["document_id"], ADMIN_CORRELATION
    )
    assert isinstance(result, ManualRetryAcknowledgement)

    completed = await repository.complete_processing(
        seeded["document_id"],
        "old-worker",
        seeded["old_fencing_token"],
        seeded["old_cycle"],
        5,
        "stale result",
        1,
    )

    assert completed is False
    document = await db[settings.mongo_collection].find_one(
        {"_id": seeded["document_object_id"]}
    )
    assert document["status"] == "pending"
    assert "content" not in document


@pytest.mark.asyncio
async def test_missing_gridfs_original_is_not_retried(retry_context):
    db, resources = retry_context
    seeded = await _insert_failed_document(db, resources)
    gridfs = GridFSRepository(db)
    assert await gridfs.delete(seeded["file_id"])

    result = await ProcessingRepository(db).retry_failed_document(
        seeded["document_id"],
        ADMIN_CORRELATION,
        gridfs_repository=gridfs,
    )

    assert result is ManualRetryResolution.GUARD_REJECTED
    document = await db[settings.mongo_collection].find_one(
        {"_id": seeded["document_object_id"]}
    )
    assert document["status"] == "failed"
    assert document.get("processing_cycle_history", []) == []


@pytest.mark.asyncio
async def test_retry_resolves_ack_lost_by_reading_committed_cycle(retry_context):
    db, resources = retry_context
    seeded = await _insert_failed_document(db, resources)
    repository = ProcessingRepository(db)
    collection = repository.collection
    update_one = collection.update_one
    calls = 0

    async def commit_then_lose_ack(*args, **kwargs):
        nonlocal calls
        calls += 1
        await update_one(*args, **kwargs)
        raise AutoReconnect("simulated lost write acknowledgement")

    collection.update_one = commit_then_lose_ack

    assert (
        await repository.retry_failed_document(
            seeded["document_id"], ADMIN_CORRELATION
        )
        is ManualRetryResolution.OBSERVED_UNCONFIRMED
    )
    assert calls == 1
    document = await db[settings.mongo_collection].find_one(
        {"_id": seeded["document_object_id"]}
    )
    assert document["status"] == "pending"
    assert document["processing_correlation_id"] == ADMIN_CORRELATION
    assert len(document["processing_cycle_history"]) == 1


@pytest.mark.asyncio
async def test_retry_does_not_repeat_write_when_ack_lost_and_readback_fails(
    retry_context,
):
    db, resources = retry_context
    seeded = await _insert_failed_document(db, resources)
    repository = ProcessingRepository(db)
    collection = repository.collection
    update_one = collection.update_one
    calls = 0

    async def commit_then_lose_ack(*args, **kwargs):
        nonlocal calls
        calls += 1
        await update_one(*args, **kwargs)
        raise AutoReconnect("simulated lost write acknowledgement")

    collection.update_one = commit_then_lose_ack
    find_one = collection.find_one

    async def fail_only_retry_read(filter, *args, **kwargs):
        if filter == {"_id": seeded["document_object_id"]} and calls:
            raise AutoReconnect("readback unavailable")
        return await find_one(filter, *args, **kwargs)

    collection.find_one = fail_only_retry_read

    result = await repository.retry_failed_document(
        seeded["document_id"], ADMIN_CORRELATION
    )

    assert result is ManualRetryResolution.UNKNOWN
    assert calls == 1
