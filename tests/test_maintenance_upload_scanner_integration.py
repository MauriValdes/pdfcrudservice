"""Read-only upload candidate scans against the isolated real MongoDB."""

from datetime import datetime, timedelta, timezone
import hashlib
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
async def test_real_mongo_scan_classifies_candidates_and_preserves_documents():
    manager = MongoDB.for_testing()
    await manager.connect()
    collection = manager.db[settings.mongo_collection]
    gridfs = GridFSRepository(manager.db)
    now = datetime.now(timezone.utc)
    owner = "integration-owner"
    token = "integration-fencing"
    docs = [
        {
            "_id": ObjectId(),
            "status": "uploading",
            "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
            "size_bytes": 9,
            "upload_owner_id": owner,
            "upload_fencing_token": token,
            "upload_lease_until": now + timedelta(minutes=1),
            "file_id": None,
        },
        {
            "_id": ObjectId(),
            "status": "uploading",
            "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
            "size_bytes": 9,
            "upload_owner_id": owner,
            "upload_fencing_token": token,
            "upload_lease_until": now - timedelta(minutes=1),
            "file_id": None,
        },
    ]
    file_id = ObjectId()
    gridfs_doc = {
        "_id": ObjectId(),
        "status": "uploading",
        "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
        "size_bytes": 9,
        "upload_owner_id": owner,
        "upload_fencing_token": token,
        "upload_lease_until": now + timedelta(minutes=1),
        "file_id": file_id,
    }
    docs.append(gridfs_doc)
    inserted_file = False
    try:
        await collection.insert_many(docs)
        await gridfs.save(
            file_id,
            "maintenance-report-only.pdf",
            b"123456789",
            metadata={
                "document_id": str(gridfs_doc["_id"]),
                "checksum": gridfs_doc["checksum"],
                "upload_owner_id": owner,
                "upload_fencing_token": token,
            },
        )
        inserted_file = True

        before = {
            row["_id"]: row
            async for row in collection.find(
                {"_id": {"$in": [doc["_id"] for doc in docs]}}
            )
        }
        scanner = UploadCandidateScanner(collection, gridfs, batch_size=3)
        results = await scanner.scan_batch(now=now)
        after = {
            row["_id"]: row
            async for row in collection.find(
                {"_id": {"$in": [doc["_id"] for doc in docs]}}
            )
        }

        assert sorted(result.classification.value for result in results) == sorted(
            [
                CandidateClassification.ACTIVE.value,
                CandidateClassification.POTENTIALLY_ABANDONED.value,
                CandidateClassification.AMBIGUOUS.value,
            ]
        )
        assert before == after
        assert (await gridfs.stat(file_id)) is not None
    finally:
        if inserted_file:
            await gridfs.delete(file_id)
        await collection.delete_many({"_id": {"$in": [doc["_id"] for doc in docs]}})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_mongo_mixed_id_types_do_not_starve_valid_candidates():
    manager = MongoDB.for_testing()
    await manager.connect()
    collection = manager.db[settings.mongo_collection]
    now = datetime.now(timezone.utc)
    suffix = uuid4().hex
    valid_doc = {
        "_id": ObjectId(),
        "status": "uploading",
        "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
        "size_bytes": 1,
        "upload_owner_id": "mixed-id-owner",
        "upload_fencing_token": "mixed-id-fence",
        "upload_lease_until": now + timedelta(minutes=1),
        "file_id": None,
    }
    invalid_doc = {
        "_id": f"maintenance-invalid-{suffix}",
        "status": "uploading",
        "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
        "size_bytes": 1,
        "upload_owner_id": "mixed-id-owner",
        "upload_fencing_token": "mixed-id-fence",
        "upload_lease_until": now + timedelta(minutes=1),
        "file_id": None,
    }
    docs = [invalid_doc, valid_doc]
    try:
        await collection.insert_many(docs)
        scanner = UploadCandidateScanner(
            collection,
            GridFSRepository(manager.db),
            batch_size=1,
        )
        reports = []
        for _ in range(4):
            reports.extend(await scanner.scan_batch(now=now))
            if {row.document_ref for row in reports} == {
                _safe_ref(valid_doc["_id"]),
                _safe_ref(invalid_doc["_id"]),
            }:
                break

        classifications = {
            row.document_ref: row.classification for row in reports
        }
        assert classifications[_safe_ref(valid_doc["_id"])] is CandidateClassification.ACTIVE
        assert classifications[_safe_ref(invalid_doc["_id"])] is CandidateClassification.AMBIGUOUS
    finally:
        await collection.delete_many(
            {"_id": {"$in": [doc["_id"] for doc in docs]}}
        )
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_mongo_null_id_is_a_cursor_value_not_cursor_absence():
    manager = MongoDB.for_testing()
    await manager.connect()
    collection = manager.db[settings.mongo_collection]
    now = datetime.now(timezone.utc)
    null_doc = _upload_doc(None, now)
    object_id_doc = _upload_doc(ObjectId(), now)
    docs = [null_doc, object_id_doc]
    try:
        await collection.insert_many(docs)
        scanner = UploadCandidateScanner(
            collection, GridFSRepository(manager.db), batch_size=1
        )

        first = await scanner.scan_batch(now=now)
        second = await scanner.scan_batch(now=now)

        assert first[0].document_ref == _safe_ref(None)
        assert first[0].classification is CandidateClassification.AMBIGUOUS
        assert second[0].document_ref == _safe_ref(object_id_doc["_id"])
        assert second[0].classification is CandidateClassification.ACTIVE
    finally:
        await collection.delete_many({"_id": {"$in": [doc["_id"] for doc in docs]}})
        await manager.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_mongo_dollar_prefixed_string_id_is_compared_as_literal():
    manager = MongoDB.for_testing()
    await manager.connect()
    collection = manager.db[settings.mongo_collection]
    now = datetime.now(timezone.utc)
    dollar_doc = _upload_doc(f"$scanner-{uuid4().hex}", now)
    object_id_doc = _upload_doc(ObjectId(), now)
    docs = [dollar_doc, object_id_doc]
    try:
        await collection.insert_many(docs)
        scanner = UploadCandidateScanner(
            collection, GridFSRepository(manager.db), batch_size=1
        )

        first = await scanner.scan_batch(now=now)
        second = await scanner.scan_batch(now=now)

        assert first[0].document_ref == _safe_ref(dollar_doc["_id"])
        assert first[0].classification is CandidateClassification.AMBIGUOUS
        assert second[0].document_ref == _safe_ref(object_id_doc["_id"])
        assert second[0].classification is CandidateClassification.ACTIVE
    finally:
        await collection.delete_many({"_id": {"$in": [doc["_id"] for doc in docs]}})
        await manager.close()


def _upload_doc(document_id, now):
    return {
        "_id": document_id,
        "status": "uploading",
        "checksum": hashlib.sha256(uuid4().bytes).hexdigest(),
        "size_bytes": 1,
        "upload_owner_id": "pagination-owner",
        "upload_fencing_token": "pagination-fence",
        "upload_lease_until": now + timedelta(minutes=1),
        "file_id": None,
    }


def _safe_ref(document_id):
    return hashlib.sha256(str(document_id).encode("utf-8")).hexdigest()[:16]
