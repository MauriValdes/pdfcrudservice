"""Real MongoDB/GridFS 6.10 actions on unique, disposable test records only."""

import asyncio
import hashlib
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
import pytest_asyncio
from bson import ObjectId

from src.config.config import MONGO_TEST_DATABASE, settings
from src.database.mongodb import MongoDB
from src.maintenance.offline_maintenance import DurableJournal, read_journal
from src.maintenance.offline_reconciliation import (
    AnomalyClass,
    OfflineAction,
    OfflineInventoryScanner,
    OfflineReconciler,
)
from src.repository.document_repository import DocumentRepository
from src.repository.gridfs_cleanup_repository import GridFSCleanupRepository
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import ProcessingRepository


class TestWindow:
    async def assert_active(self):
        return None

    async def revalidate(self, _candidate, _operation):
        return None


@pytest_asyncio.fixture
async def offline_mongo_context():
    manager = MongoDB.for_testing()
    owned_document_ids: list[ObjectId] = []
    owned_file_ids: list[ObjectId] = []
    await manager.connect()
    try:
        if (
            manager._testing is not True
            or manager.db is None
            or manager.db.name != MONGO_TEST_DATABASE
        ):
            raise RuntimeError("Offline reconciliation tests require pdf_database_test.")
        yield manager.db, owned_document_ids, owned_file_ids
    finally:
        if manager.db is not None:
            if manager._testing is not True or manager.db.name != MONGO_TEST_DATABASE:
                raise RuntimeError("Refusing cleanup outside pdf_database_test.")
            documents = manager.db[settings.mongo_collection]
            for document_id in owned_document_ids:
                await documents.delete_one({"_id": document_id})
            for file_id in owned_file_ids:
                await manager.db["fs.files"].delete_one({"_id": file_id})
                await manager.db["fs.chunks"].delete_many({"files_id": file_id})
        await manager.close()


def _upload_document(doc_id, content, *, status="uploading", file_id=None):
    now = datetime.now(timezone.utc)
    return {
        "_id": doc_id,
        "filename": f"offline-{doc_id}.pdf",
        "status": status,
        "checksum": hashlib.sha256(content).hexdigest(),
        "size_bytes": len(content),
        "upload_owner_id": f"owner-{uuid4()}",
        "upload_fencing_token": f"fence-{uuid4()}",
        "upload_lease_until": now - timedelta(minutes=2),
        "file_id": file_id,
        "created_at": now - timedelta(minutes=5),
        "updated_at": now - timedelta(minutes=2),
    }


def _metadata(document):
    return {
        "document_id": str(document["_id"]),
        "checksum": document["checksum"],
        "upload_owner_id": document["upload_owner_id"],
        "upload_fencing_token": document["upload_fencing_token"],
    }


def _components(db, tmp_path):
    documents = db[settings.mongo_collection]
    gridfs = GridFSRepository(db)
    processing = ProcessingRepository(db)
    cleanup = GridFSCleanupRepository(db, gridfs_repository=gridfs)
    scanner = OfflineInventoryScanner(
        documents,
        gridfs,
        processing,
        cleanup,
        batch_size=50,
        max_upload_bytes=1024 * 1024,
    )
    reconciler = OfflineReconciler(
        scanner,
        documents=documents,
        document_repository=DocumentRepository(db),
        gridfs_repository=gridfs,
        gridfs_cleanup_repository=cleanup,
        processing_repository=processing,
        journal=DurableJournal(tmp_path / f"{uuid4()}.jsonl"),
        window=TestWindow(),
    )
    return documents, gridfs, processing, scanner, reconciler


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_mongo_association_handles_bson_timestamp_precision_and_shared_refs(
    offline_mongo_context, tmp_path
):
    db, owned_docs, owned_files = offline_mongo_context
    documents, gridfs, _, scanner, reconciler = _components(db, tmp_path)
    content = b"%PDF-1.7\nreal offline association\n%%EOF"
    doc_id, file_id = ObjectId(), ObjectId()
    owned_docs.append(doc_id)
    owned_files.append(file_id)
    document = _upload_document(doc_id, content)
    # Mongo BSON dates have millisecond precision; allow a non-zero sub-ms input.
    document["upload_lease_until"] = (
        datetime.now(timezone.utc) - timedelta(minutes=2)
    ).replace(microsecond=987654)
    try:
        await documents.insert_one(document)
        await gridfs.save(
            file_id, document["filename"], content, metadata=_metadata(document)
        )
        report = await scanner.scan_batch()
        candidate = next(
            item
            for item in report.items
            if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
            and item._document_id == doc_id
        )
        result = await reconciler.execute(
            candidate,
            OfflineAction.ASSOCIATE_COMPLETE,
            lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
        )
        persisted = await documents.find_one({"_id": doc_id})
        assert result.outcome == "associated"
        assert persisted["status"] == "pending"
        assert persisted["file_id"] == file_id

        shared_doc_id = ObjectId()
        owned_docs.append(shared_doc_id)
        await documents.insert_one(
            {
                "_id": shared_doc_id,
                "filename": "shared-reference.pdf",
                "status": "failed",
                "file_id": file_id,
            }
        )
        # A fresh cleanup candidate must not authorize deletion of shared data.
        persisted.update(
            status="completed",
            processing_cycle_id="cycle-shared",
            completed_at=datetime.now(timezone.utc),
            original_cleanup_status="pending",
            content="stored",
            page_count=1,
        )
        await documents.replace_one({"_id": doc_id}, persisted)
        new_report = await scanner.scan_batch()
        shared_items = [
            item
            for item in new_report.items
            if item.classification is AnomalyClass.SHARED_REFERENCE
            and item._file_id == file_id
        ]
        assert shared_items
        rejected = await reconciler.execute(
            shared_items[0], OfflineAction.CLEAN_COMPLETED_ORIGINAL
        )
        assert rejected.outcome == "rejected"
        assert await gridfs.stat(file_id) is not None
    finally:
        await gridfs.delete(file_id)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_mongo_interrupted_association_preserves_file_and_chunks_after_lease_expiry(
    offline_mongo_context, tmp_path, monkeypatch
):
    db, owned_docs, owned_files = offline_mongo_context
    documents, gridfs, _, scanner, reconciler = _components(db, tmp_path)
    content = b"%PDF-1.7\nownership acquired, finalization interrupted\n%%EOF"
    doc_id, file_id = ObjectId(), ObjectId()
    owned_docs.append(doc_id)
    owned_files.append(file_id)
    document = _upload_document(doc_id, content)
    await documents.insert_one(document)
    await gridfs.save(file_id, document["filename"], content, metadata=_metadata(document))
    candidate = next(
        item for item in (await scanner.scan_batch()).items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
        and item._document_id == doc_id
    )
    async def interrupt_finalize(*_args):
        raise TimeoutError("injected interruption after durable ownership acquisition")

    monkeypatch.setattr(reconciler.document_repository, "finalize_upload", interrupt_finalize)
    result = await reconciler.execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(milliseconds=500),
    )
    assert result.outcome == "ambiguous"
    persisted = await documents.find_one({"_id": doc_id})
    assert persisted["status"] == "uploading"
    assert persisted["file_id"] is None
    assert await gridfs.stat(file_id) is not None
    assert await db["fs.chunks"].find_one({"files_id": file_id}) is not None

    await asyncio.sleep(0.6)
    later_report = await scanner.scan_batch()
    assert not any(
        item.classification is AnomalyClass.COMPLETE_RECOVERABLE
        and item._document_id == doc_id
        for item in later_report.items
    )
    assert any(
        item.classification is AnomalyClass.AMBIGUOUS_WRITE
        and item._document_id == doc_id
        for item in later_report.items
    )
    assert await gridfs.stat(file_id) is not None
    assert await db["fs.chunks"].find_one({"files_id": file_id}) is not None
    events = read_journal(reconciler.journal.path)
    assert len({row["run_id"] for row in events}) == 1
    assert any(
        row["event"] == "candidate_operation_result"
        and row.get("operation") == "finalize_upload"
        and row.get("outcome") == "ambiguous"
        for row in events
    )
    assert (await documents.find_one({"_id": doc_id}))["status"] == "uploading"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_gridfs_identifiable_partial_is_deleted_and_verified(
    offline_mongo_context, tmp_path
):
    db, owned_docs, owned_files = offline_mongo_context
    documents, gridfs, _, scanner, reconciler = _components(db, tmp_path)
    complete_content = b"%PDF-1.7\ncontent expected for the upload\n%%EOF"
    partial_content = complete_content[:17]
    doc_id, file_id = ObjectId(), ObjectId()
    owned_docs.append(doc_id)
    owned_files.append(file_id)
    document = _upload_document(doc_id, complete_content)
    try:
        await documents.insert_one(document)
        await gridfs.save(
            file_id, document["filename"], partial_content, metadata=_metadata(document)
        )
        report = await scanner.scan_batch()
        candidate = next(
            item
            for item in report.items
            if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
            and item._document_id == doc_id
        )
        result = await reconciler.execute(candidate, OfflineAction.DELETE_PARTIAL)
        assert result.outcome == "deleted_verified_absent"
        assert await db["fs.files"].find_one({"_id": file_id}) is None
        assert await db["fs.chunks"].find_one({"files_id": file_id}) is None
        assert (await documents.find_one({"_id": doc_id}))["status"] == "uploading"
    finally:
        await gridfs.delete(file_id)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_completed_cleanup_uses_exact_millisecond_timestamp_and_preserves_shared(
    offline_mongo_context, tmp_path
):
    db, owned_docs, owned_files = offline_mongo_context
    documents, gridfs, _, scanner, reconciler = _components(db, tmp_path)
    content = b"%PDF-1.7\ncompleted original fixture\n%%EOF"
    doc_id, file_id = ObjectId(), ObjectId()
    owned_docs.append(doc_id)
    owned_files.append(file_id)
    document = _upload_document(doc_id, content, status="completed", file_id=file_id)
    completed_at = datetime.now(timezone.utc).replace(microsecond=876543)
    document.update(
        processing_cycle_id="cycle-offline-cleanup",
        completed_at=completed_at,
        original_cleanup_status="pending",
        content="persisted result",
        page_count=1,
    )
    try:
        await documents.insert_one(document)
        await gridfs.save(
            file_id, document["filename"], content, metadata=_metadata(document)
        )
        report = await scanner.scan_batch()
        candidate = next(
            item
            for item in report.items
            if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
            and item._document_id == doc_id
        )
        result = await reconciler.execute(
            candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
        )
        persisted = await documents.find_one({"_id": doc_id})
        assert result.outcome == "cleanup_confirmed"
        assert persisted["processing_cycle_id"] == "cycle-offline-cleanup"
        assert persisted["completed_at"].microsecond == 876000
        assert persisted["original_cleanup_status"] == "completed"
        assert await db["fs.files"].find_one({"_id": file_id}) is None
        assert await db["fs.chunks"].find_one({"files_id": file_id}) is None

        # Recreate only this test-owned file and a second live ref; no deletion is allowed.
        await gridfs.save(
            file_id, document["filename"], content, metadata=_metadata(document)
        )
        shared_doc_id = ObjectId()
        owned_docs.append(shared_doc_id)
        await documents.insert_one(
            {"_id": shared_doc_id, "filename": "shared.pdf", "status": "failed", "file_id": file_id}
        )
        assert await gridfs.stat(file_id) is not None
    finally:
        await gridfs.delete(file_id)
