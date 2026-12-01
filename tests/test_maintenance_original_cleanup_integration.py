"""Mongo/GridFS integration coverage for fail-closed original cleanup."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from bson import ObjectId

from src.config.config import MONGO_TEST_DATABASE, settings
from src.database.mongodb import MongoDB
from src.maintenance.original_cleanup_scanner import (
    CleanupClassification,
    OriginalCleanupScanner,
)
from src.repository.gridfs_cleanup_repository import GridFSCleanupRepository
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import ProcessingRepository


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_completed_candidate_is_verified_but_preserved_online():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    file_id = ObjectId()
    document_id = ObjectId()
    content = b"%PDF-1.7\ncompleted result\n%%EOF"
    checksum = "a" * 64
    cycle_id = str(uuid4())
    completed_at = datetime.now(timezone.utc).replace(microsecond=0)
    document = _completed_doc(
        document_id,
        file_id,
        cycle_id,
        completed_at,
        checksum,
        size_bytes=len(content),
    )
    try:
        if manager.db.name != MONGO_TEST_DATABASE:
            raise RuntimeError("Cleanup test must only use isolated test Mongo.")
        await documents.insert_one(document)
        await gridfs.save(
            file_id,
            "completed-original.pdf",
            content,
            metadata={
                "document_id": str(document_id),
                "checksum": checksum,
            },
        )
        scanner = _scanner(manager, documents, gridfs)

        result = (await scanner.scan_batch())[0]
        persisted = await documents.find_one({"_id": document_id})

        assert result.classification is CleanupClassification.DEFERRED_OFFLINE
        assert result.reason == "online_reference_and_writer_exclusion_unproven"
        assert persisted["status"] == "completed"
        assert persisted["original_cleanup_status"] == "pending"
        assert await gridfs.read(file_id) == content
    finally:
        await manager.db["fs.files"].delete_one({"_id": file_id})
        await manager.db["fs.chunks"].delete_many({"files_id": file_id})
        await documents.delete_many({"_id": {"$in": [document_id]}})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_shared_reference_blocks_candidate_and_preserves_gridfs():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    file_id = ObjectId()
    document_id = ObjectId()
    shared_document_id = ObjectId()
    content = b"%PDF-1.7\nshared original\n%%EOF"
    checksum = "b" * 64
    cycle_id = str(uuid4())
    completed_at = datetime.now(timezone.utc).replace(microsecond=0)
    document = _completed_doc(
        document_id,
        file_id,
        cycle_id,
        completed_at,
        checksum,
        size_bytes=len(content),
    )
    shared = {
        "_id": shared_document_id,
        "status": "completed",
        "file_id": file_id,
        "original_cleanup_status": "completed",
    }
    try:
        await documents.insert_many([document, shared])
        await gridfs.save(
            file_id,
            "shared-original.pdf",
            content,
            metadata={
                "document_id": str(document_id),
                "checksum": checksum,
            },
        )

        result = (await _scanner(manager, documents, gridfs).scan_batch())[0]

        assert result.classification is CleanupClassification.AMBIGUOUS
        assert result.reason == "candidate_identity_or_reference_check_failed"
        assert await manager.db["fs.files"].find_one({"_id": file_id}) is not None
        assert await manager.db["fs.chunks"].find_one(
            {"files_id": file_id}
        ) is not None
        persisted = await documents.find_one({"_id": document_id})
        assert persisted["original_cleanup_status"] == "pending"
    finally:
        await manager.db["fs.files"].delete_one({"_id": file_id})
        await manager.db["fs.chunks"].delete_many({"files_id": file_id})
        await documents.delete_many(
            {"_id": {"$in": [document_id, shared_document_id]}}
        )
        await manager.close()


def _scanner(manager, documents, gridfs):
    return OriginalCleanupScanner(
        documents,
        ProcessingRepository(manager.db),
        gridfs,
        GridFSCleanupRepository(manager.db, gridfs),
        batch_size=10,
    )


def _completed_doc(
    document_id,
    file_id,
    cycle_id,
    completed_at,
    checksum,
    *,
    size_bytes,
):
    return {
        "_id": document_id,
        "status": "completed",
        "processing_cycle_id": cycle_id,
        "completed_at": completed_at,
        "file_id": file_id,
        "original_cleanup_status": "pending",
        "original_deleted_at": None,
        "content": "persisted extraction",
        "page_count": 1,
        "checksum": checksum,
        "size_bytes": size_bytes,
        "updated_at": completed_at,
    }
