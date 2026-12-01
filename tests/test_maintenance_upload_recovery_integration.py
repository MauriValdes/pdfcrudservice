"""Real GridFS integrity checks; association stays gated offline."""

import hashlib
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from bson import ObjectId

from src.config.config import settings
from src.database.mongodb import MongoDB
from src.maintenance.upload_scanner import (
    CandidateClassification,
    UploadCandidateScanner,
)
from src.repository.gridfs_repository import GridFSRepository


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_gridfs_integrity_is_verified_but_association_is_deferred():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    content = b"%PDF-1.7\nverified test content\n%%EOF"
    checksum = hashlib.sha256(content).hexdigest()
    doc_id = ObjectId()
    file_id = ObjectId()
    now = datetime.now(timezone.utc)
    document = _upload_document(doc_id, checksum, len(content), now)
    metadata = {
        "document_id": str(doc_id),
        "checksum": checksum,
        "upload_owner_id": document["upload_owner_id"],
        "upload_fencing_token": document["upload_fencing_token"],
    }
    try:
        await documents.insert_one(document)
        await gridfs.save(file_id, "verified.pdf", content, metadata=metadata)
        scanner = UploadCandidateScanner(
            documents,
            gridfs,
            batch_size=1,
        )

        result = (await scanner.scan_batch(now=now))[0]
        persisted = await documents.find_one({"_id": doc_id})

        assert result.classification is CandidateClassification.DEFERRED_OFFLINE
        assert "writer_quiescence_unproven" in result.reason
        assert persisted["status"] == "uploading"
        assert persisted.get("file_id") is None
        assert (await gridfs.stat(file_id)).length == len(content)
    finally:
        await gridfs.delete(file_id)
        await documents.delete_one({"_id": doc_id})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_gridfs_missing_chunk_is_ambiguous_and_preserved():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    content = b"%PDF-1.7\nchunk integrity test\n%%EOF"
    checksum = hashlib.sha256(content).hexdigest()
    doc_id = ObjectId()
    file_id = ObjectId()
    now = datetime.now(timezone.utc)
    document = _upload_document(doc_id, checksum, len(content), now)
    metadata = {
        "document_id": str(doc_id),
        "checksum": checksum,
        "upload_owner_id": document["upload_owner_id"],
        "upload_fencing_token": document["upload_fencing_token"],
    }
    try:
        await documents.insert_one(document)
        await gridfs.save(file_id, "partial.pdf", content, metadata=metadata)
        await manager.db["fs.chunks"].delete_one({"files_id": file_id})
        scanner = UploadCandidateScanner(documents, gridfs, batch_size=1)

        result = (await scanner.scan_batch(now=now))[0]
        persisted_file = await manager.db["fs.files"].find_one({"_id": file_id})
        persisted_doc = await documents.find_one({"_id": doc_id})

        assert result.classification is CandidateClassification.AMBIGUOUS
        assert result.reason.endswith("_offline_review_required")
        assert persisted_file is not None
        assert persisted_doc["status"] == "uploading"
        assert persisted_doc.get("file_id") is None
    finally:
        await gridfs.delete(file_id)
        await documents.delete_one({"_id": doc_id})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_owner_takeover_during_inspection_never_associates_stale_file():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    content = b"%PDF-1.7\nowner race test\n%%EOF"
    checksum = hashlib.sha256(content).hexdigest()
    doc_id = ObjectId()
    file_id = ObjectId()
    now = datetime.now(timezone.utc)
    document = _upload_document(doc_id, checksum, len(content), now)
    metadata = {
        "document_id": str(doc_id),
        "checksum": checksum,
        "upload_owner_id": document["upload_owner_id"],
        "upload_fencing_token": document["upload_fencing_token"],
    }

    class TakeoverDuringLookup:
        def __init__(self):
            self.taken_over = False

        async def find_upload_files(self, document_id, *, limit):
            if not self.taken_over:
                self.taken_over = True
                await documents.update_one(
                    {"_id": doc_id, "status": "uploading"},
                    {
                        "$set": {
                            "upload_owner_id": "new-post-owner",
                            "upload_fencing_token": "new-post-fence",
                            "upload_lease_until": now + timedelta(minutes=5),
                        }
                    },
                )
            return await gridfs.find_upload_files(document_id, limit=limit)

        async def read(self, candidate_file_id):
            return await gridfs.read(candidate_file_id)

        async def iter_read_chunks(self, candidate_file_id, *, block_size):
            async for block in gridfs.iter_read_chunks(
                candidate_file_id,
                block_size=block_size,
            ):
                yield block

    try:
        await documents.insert_one(document)
        await gridfs.save(file_id, "owner-race.pdf", content, metadata=metadata)
        scanner = UploadCandidateScanner(
            documents,
            TakeoverDuringLookup(),
            batch_size=1,
        )

        result = (await scanner.scan_batch(now=now))[0]
        persisted = await documents.find_one({"_id": doc_id})

        assert result.classification is CandidateClassification.DEFERRED_OFFLINE
        assert persisted["upload_owner_id"] == "new-post-owner"
        assert persisted["upload_fencing_token"] == "new-post-fence"
        assert persisted["status"] == "uploading"
        assert persisted.get("file_id") is None
    finally:
        await gridfs.delete(file_id)
        await documents.delete_one({"_id": doc_id})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_writer_paused_before_gridfs_close_is_preserved_and_not_associated():
    manager = MongoDB.for_testing()
    await manager.connect()
    documents = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    content = b"%PDF-1.7\nwriter still open\n%%EOF"
    checksum = hashlib.sha256(content).hexdigest()
    doc_id = ObjectId()
    file_id = ObjectId()
    now = datetime.now(timezone.utc)
    document = _upload_document(doc_id, checksum, len(content), now)
    metadata = {
        "document_id": str(doc_id),
        "checksum": checksum,
        "upload_owner_id": document["upload_owner_id"],
        "upload_fencing_token": document["upload_fencing_token"],
    }
    upload = None
    try:
        await documents.insert_one(document)
        upload = gridfs._bucket().open_upload_stream_with_id(
            file_id,
            "writer-paused.pdf",
            metadata=metadata,
        )
        await upload.write(content)
        assert upload.delegate._closed is False

        result = (
            await UploadCandidateScanner(
                documents,
                gridfs,
                batch_size=1,
            ).scan_batch(now=now)
        )[0]

        assert await manager.db["fs.files"].find_one({"_id": file_id}) is None
        assert result.classification is CandidateClassification.DEFERRED_OFFLINE
        assert "writer_quiescence_unproven" in result.reason
        persisted = await documents.find_one({"_id": doc_id})
        assert persisted["status"] == "uploading"
        assert persisted.get("file_id") is None
    finally:
        if upload is not None:
            await upload.abort()
        await manager.db["fs.chunks"].delete_many({"files_id": file_id})
        await manager.db["fs.files"].delete_one({"_id": file_id})
        await documents.delete_one({"_id": doc_id})
        await manager.close()


def _upload_document(doc_id, checksum, size, now):
    return {
        "_id": doc_id,
        "status": "uploading",
        "checksum": checksum,
        "size_bytes": size,
        "upload_owner_id": f"maintenance-owner-{uuid4()}",
        "upload_fencing_token": f"maintenance-fence-{uuid4()}",
        "upload_lease_until": now - timedelta(minutes=1),
        "file_id": None,
    }
