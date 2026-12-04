"""Isolated 6.10 inventory and action tests; never wired to an operational entrypoint."""

import asyncio
import hashlib
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from bson import ObjectId, int64

from src.maintenance.offline_maintenance import DurableJournal, read_journal
from src.repository.processing_repository import CleanupConfirmation
from src.maintenance.offline_reconciliation import (
    AnomalyClass,
    OfflineAction,
    OfflineInventoryScanner,
    OfflineReconciler,
)


class Cursor:
    def __init__(self, rows):
        self.rows = list(rows)

    def sort(self, _keys):
        self.rows.sort(key=lambda row: (row["_id"] is not None, row["_id"] or ""))
        return self

    def limit(self, amount):
        self.rows = self.rows[:amount]
        return self

    async def to_list(self, length):
        return self.rows[:length]


class Collection:
    def __init__(self, rows=None):
        self.rows = list(rows or [])
        self.writes = []

    def find(self, query=None, _projection=None):
        query = query or {}
        rows = self.rows
        if "$expr" in query:
            after = query["$expr"]["$gt"][1]["$literal"]
            rows = [
                row
                for row in rows
                if (after is None and row["_id"] is not None)
                or (after is not None and row["_id"] is not None and row["_id"] > after)
            ]
        if "_id" in query and not isinstance(query["_id"], dict):
            rows = [row for row in rows if row.get("_id") == query["_id"]]
        if "_id" in query and isinstance(query["_id"], dict):
            if "$gt" in query["_id"]:
                rows = [row for row in rows if row["_id"] > query["_id"]["$gt"]]
            elif "$ne" in query["_id"]:
                rows = [row for row in rows if row["_id"] != query["_id"]["$ne"]]
        for key in ("status", "original_cleanup_status", "file_id"):
            if key in query:
                value = query[key]
                if isinstance(value, dict) and "$in" in value:
                    rows = [row for row in rows if row.get(key) in value["$in"]]
                elif value is None:
                    rows = [row for row in rows if row.get(key) is None]
                else:
                    rows = [row for row in rows if row.get(key) == value]
        if "metadata.document_id" in query:
            expected = query["metadata.document_id"]
            rows = [
                row for row in rows
                if row.get("metadata", {}).get("document_id") == expected
            ]
        if "files_id" in query:
            rows = [row for row in rows if row.get("files_id") == query["files_id"]]
        return Cursor(rows)

    async def find_one(self, query, _projection=None):
        rows = await self.find(query).limit(1).to_list(length=1)
        return rows[0] if rows else None

    async def count_documents(self, query):
        return len(await self.find(query).to_list(length=10000))

    async def update_one(self, query, update, **_kwargs):
        self.writes.append((query, update))
        for row in self.rows:
            if row.get("_id") == query.get("_id"):
                for key, value in update.get("$set", {}).items():
                    row[key] = value
                return type("UpdateResult", (), {"matched_count": 1})()
        return type("UpdateResult", (), {"matched_count": 0})()


class FakeGridFS:
    def __init__(self, files=None, chunks=None):
        self.files = Collection(files)
        self.chunks = Collection(chunks)
        self.deletes = []
        self.fail_delete_after_removal = False
        self.leave_chunks_after_delete = False
        self.on_delete = None

    async def find_upload_files(self, document_id, *, limit):
        return await self.files.find(
            {"metadata.document_id": document_id}
        ).limit(limit).to_list(length=limit)

    async def stat(self, file_id):
        file = await self.files.find_one({"_id": file_id})
        if file is None:
            return None
        return type(
            "FileInfo",
            (),
            {
                "file_id": file_id,
                "length": file["length"],
                "metadata": file.get("metadata"),
            },
        )()

    async def iter_read_chunks(self, file_id, *, block_size):
        file = await self.files.find_one({"_id": file_id})
        content = file.get("content", b"") if file else b""
        for offset in range(0, len(content), block_size):
            yield content[offset : offset + block_size]

    async def delete(self, file_id):
        self.deletes.append(file_id)
        self.files.rows[:] = [row for row in self.files.rows if row["_id"] != file_id]
        if not self.leave_chunks_after_delete:
            self.chunks.rows[:] = [
                row for row in self.chunks.rows if row["files_id"] != file_id
            ]
        if self.on_delete is not None:
            self.on_delete()
        if self.fail_delete_after_removal:
            raise RuntimeError("lost delete acknowledgement")


class FakeProcessing:
    def __init__(self, documents):
        self.documents = documents
        self.confirmations = 0
        self.fail_confirmation = False
        self.fail_confirmation_after_write = False
        self.confirmation_mutation = None

    async def validate_original_cleanup_candidate(
        self, doc_id, cycle_id, completed_at, file_id
    ):
        doc = await self.documents.find_one({"_id": ObjectId(doc_id)})
        if not doc:
            return False
        if not (
            doc.get("status") == "completed"
            and doc.get("original_cleanup_status") == "pending"
            and doc.get("processing_cycle_id") == cycle_id
            and doc.get("completed_at") == completed_at
            and doc.get("file_id") == file_id
        ):
            return False
        refs = await self.documents.find({"file_id": file_id}).limit(2).to_list(2)
        return len(refs) == 1

    async def confirm_original_cleanup(
        self, doc_id, cycle_id, completed_at, file_id, confirmed_at
    ):
        self.confirmations += 1
        if self.fail_confirmation:
            raise RuntimeError("lost confirmation acknowledgement")
        doc = await self.documents.find_one({"_id": ObjectId(doc_id)})
        if doc is None or doc.get("file_id") != file_id:
            return CleanupConfirmation.STALE
        doc["original_cleanup_status"] = "completed"
        doc["original_deleted_at"] = confirmed_at
        if self.confirmation_mutation is not None:
            self.confirmation_mutation(doc)
        if self.fail_confirmation_after_write:
            raise RuntimeError("lost confirmation acknowledgement after commit")
        return CleanupConfirmation.CONFIRMED


class FakeDocumentRepository:
    def __init__(self, documents):
        self.documents = documents
        self.acquisitions = 0
        self.finalizations = 0
        self.fail_finalize_after_write = False

    async def acquire_upload_ownership(
        self, checksum, upload_owner_id, upload_fencing_token, upload_lease_until
    ):
        self.acquisitions += 1
        doc = next((d for d in self.documents.rows if d.get("checksum") == checksum), None)
        now = datetime.now(timezone.utc)
        if (
            doc is None
            or doc.get("status") != "uploading"
            or doc.get("file_id") is not None
            or doc.get("upload_lease_until") is None
            or doc["upload_lease_until"] >= now
        ):
            return None, False
        doc["upload_owner_id"] = upload_owner_id
        doc["upload_fencing_token"] = upload_fencing_token
        doc["upload_lease_until"] = upload_lease_until
        return type("Owned", (), {**doc, "id": str(doc["_id"])})(), True

    async def finalize_upload(self, doc_id, upload_owner_id, fencing, file_id):
        self.finalizations += 1
        doc = await self.documents.find_one({"_id": ObjectId(doc_id)})
        if (
            doc is None
            or doc.get("status") != "uploading"
            or doc.get("upload_owner_id") != upload_owner_id
            or doc.get("upload_fencing_token") != fencing
            or doc.get("upload_lease_until") < datetime.now(timezone.utc)
            or doc.get("file_id") is not None
        ):
            return False
        doc["file_id"] = file_id
        doc["status"] = "pending"
        if self.fail_finalize_after_write:
            raise RuntimeError("lost finalize acknowledgement")
        return True


class FakeWindow:
    def __init__(self):
        self.active = True
        self.revalidations = []

    async def assert_active(self):
        if not self.active:
            raise RuntimeError("window expired")

    async def revalidate(self, candidate, operation):
        await self.assert_active()
        self.revalidations.append((candidate.candidate_id, operation))


def _upload(*, content=b"exact content", length=None, file_id=None, **overrides):
    now = datetime.now(timezone.utc)
    doc_id = ObjectId()
    checksum = hashlib.sha256(b"exact content").hexdigest()
    document = {
        "_id": doc_id,
        "filename": "sample.pdf",
        "status": "uploading",
        "checksum": checksum,
        "size_bytes": len(b"exact content"),
        "upload_owner_id": "old-owner",
        "upload_fencing_token": "old-fence",
        "upload_lease_until": now - timedelta(minutes=2),
        "file_id": None,
    }
    document.update(overrides)
    file_id = file_id or ObjectId()
    file = {
        "_id": file_id,
        "length": len(content) if length is None else length,
        "metadata": {
            "document_id": str(doc_id),
            "checksum": checksum,
            "upload_owner_id": document["upload_owner_id"],
            "upload_fencing_token": document["upload_fencing_token"],
        },
        "content": content,
    }
    chunk = {"_id": ObjectId(), "files_id": file_id, "n": 0, "data": content}
    return document, file, chunk


def _completed(*, file_id=None, **overrides):
    document, file, chunk = _upload()
    completed_at = datetime.now(timezone.utc)
    completed_at = completed_at.replace(
        microsecond=(completed_at.microsecond // 1000) * 1000
    )
    document.update(
        status="completed",
        processing_cycle_id="cycle-1",
        completed_at=completed_at,
        original_cleanup_status="pending",
        content="persisted",
        page_count=1,
    )
    document["file_id"] = file_id or file["_id"]
    document.update(overrides)
    file["metadata"]["document_id"] = str(document["_id"])
    return document, file, chunk


def _system(documents=None, files=None, chunks=None, *, batch_size=100):
    docs = Collection(documents or [])
    gridfs = FakeGridFS(files, chunks)
    processing = FakeProcessing(docs)
    cleanup = SimpleNamespace(delete_and_verify_absent=_cleanup_delete(gridfs))
    scanner = OfflineInventoryScanner(
        docs,
        gridfs,
        processing,
        cleanup,
        batch_size=batch_size,
        max_upload_bytes=1024 * 1024,
    )
    doc_repo = FakeDocumentRepository(docs)
    return docs, gridfs, processing, cleanup, scanner, doc_repo


def _cleanup_delete(gridfs):
    async def delete_and_verify_absent(file_id):
        await gridfs.delete(file_id)
        return (
            await gridfs.files.find_one({"_id": file_id}) is None
            and await gridfs.chunks.find_one({"files_id": file_id}) is None
        )

    return delete_and_verify_absent


def _reconciler(tmp_path, system, window=None):
    docs, gridfs, processing, cleanup, scanner, doc_repo = system
    window = window or FakeWindow()
    return OfflineReconciler(
        scanner,
        documents=docs,
        document_repository=doc_repo,
        gridfs_repository=gridfs,
        gridfs_cleanup_repository=cleanup,
        processing_repository=processing,
        journal=DurableJournal(tmp_path / "reconcile.jsonl"),
        window=window,
    )


@pytest.mark.asyncio
async def test_inventory_classifies_all_required_anomaly_families():
    complete = _upload()
    partial = _upload(content=b"exact", length=5)
    ambiguous = _upload(content=b"wrong content")
    cleanup = _completed()
    failed = _upload()
    failed[0]["status"] = "failed"
    failed_file = failed[1]
    reservation = _upload()
    shared_id = ObjectId()
    shared_one = {"_id": ObjectId(), "status": "failed", "file_id": shared_id}
    shared_two = {"_id": ObjectId(), "status": "failed", "file_id": shared_id}
    shared_file = {
        "_id": shared_id,
        "length": 3,
        "metadata": {},
        "content": b"abc",
    }
    orphan = {"_id": ObjectId(), "length": 1, "metadata": {}, "content": b"x"}
    orphan_chunk = {
        "_id": ObjectId(),
        "files_id": ObjectId(),
        "n": 0,
        "data": b"orphan",
    }
    docs, gridfs, _, _, scanner, _ = _system(
        [
            complete[0], partial[0], ambiguous[0], cleanup[0],
            failed[0], shared_one, shared_two, reservation[0],
        ],
        [complete[1], partial[1], ambiguous[1], cleanup[1], failed_file, shared_file, orphan],
        [complete[2], partial[2], ambiguous[2], cleanup[2], failed[2], orphan_chunk],
    )
    # No file is attached to the reservation; it remains eligible for same-checksum POST.
    gridfs.files.rows.remove(reservation[1]) if reservation[1] in gridfs.files.rows else None

    report = await scanner.scan_batch()
    classes = {item.classification for item in report.items}
    assert {
        AnomalyClass.COMPLETE_RECOVERABLE,
        AnomalyClass.IDENTIFIABLE_PARTIAL,
        AnomalyClass.AMBIGUOUS_WRITE,
        AnomalyClass.COMPLETED_CLEANUP_PENDING,
        AnomalyClass.FILE_WITHOUT_DOCUMENT,
        AnomalyClass.CHUNKS_WITHOUT_METADATA,
        AnomalyClass.SHARED_REFERENCE,
        AnomalyClass.HISTORICAL_OR_UNKNOWN,
        AnomalyClass.UPLOAD_RESERVATION_WITHOUT_FILE,
    } <= classes, [(item.classification.value, item.reason) for item in report.items]
    assert not docs.writes and not gridfs.deletes
    assert all(item.candidate_id and item.identity_hash for item in report.items)
    rendered = str(report.to_dict())
    assert all(str(doc["_id"]) not in rendered for doc in docs.rows)
    assert all(str(file["_id"]) not in rendered for file in gridfs.files.rows)


@pytest.mark.asyncio
async def test_inventory_is_bounded_and_checksum_mismatch_is_ambiguous():
    entries = [_upload() for _ in range(5)]
    system = _system(
        [entry[0] for entry in entries],
        [entry[1] for entry in entries],
        [entry[2] for entry in entries],
        batch_size=2,
    )
    report = await system[4].scan_batch()
    assert report.scanned_documents <= 2
    assert report.scanned_files <= 2
    assert report.scanned_chunks <= 2
    next_batch = await system[4].scan_batch()
    assert next_batch.scanned_documents <= 2
    assert next_batch.scanned_files <= 2
    assert next_batch.scanned_chunks <= 2

    bad = _upload(content=b"bad content!!")
    bad_system = _system([bad[0]], [bad[1]], [bad[2]])
    bad_report = await bad_system[4].scan_batch()
    assert AnomalyClass.AMBIGUOUS_WRITE in {
        item.classification for item in bad_report.items
    }


@pytest.mark.asyncio
async def test_scan_all_collects_complete_inventory_with_bounded_pages():
    entries = [_upload() for _ in range(5)]
    system = _system(
        [entry[0] for entry in entries],
        [entry[1] for entry in entries],
        [entry[2] for entry in entries],
        batch_size=2,
    )
    scanner = system[4]

    report = await scanner.scan_all(max_items=10)

    assert report.scanned_documents == 5
    assert report.scanned_files == 5
    assert report.scanned_chunks == 5
    assert len(report.items) == 5
    assert all(scanner._issued.get(item.candidate_id) is item for item in report.items)
    assert not system[0].writes and not system[1].deletes


@pytest.mark.asyncio
async def test_scan_all_rejects_candidate_limit_before_any_mutation():
    entries = [_upload() for _ in range(3)]
    system = _system(
        [entry[0] for entry in entries],
        [entry[1] for entry in entries],
        [entry[2] for entry in entries],
        batch_size=2,
    )

    with pytest.raises(ValueError, match="max_items"):
        await system[4].scan_all(max_items=2)

    assert not system[0].writes and not system[1].deletes


@pytest.mark.asyncio
async def test_null_id_pagination_and_unexpected_status_types_fail_closed():
    null_doc = {"_id": None, "status": ["unexpected"], "file_id": None}
    ordinary_doc = {
        "_id": ObjectId(),
        "status": {"legacy": "shape"},
        "file_id": None,
    }
    system = _system([null_doc, ordinary_doc], batch_size=1)
    first = await system[4].scan_batch()
    second = await system[4].scan_batch()
    classes = {
        item.classification
        for item in (*first.items, *second.items)
    }
    assert AnomalyClass.HISTORICAL_OR_UNKNOWN in classes
    assert first.scanned_documents == second.scanned_documents == 1


@pytest.mark.asyncio
async def test_bson_int64_lengths_and_non_utc_millisecond_lease_are_supported():
    now = datetime.now(timezone.utc)
    local_tz = timezone(timedelta(hours=5, minutes=30))
    entry = _upload(
        upload_lease_until=(now - timedelta(seconds=5)).astimezone(local_tz),
        size_bytes=int64.Int64(len(b"exact content")),
    )
    entry[1]["length"] = int64.Int64(entry[1]["length"])
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    assert AnomalyClass.COMPLETE_RECOVERABLE in {
        item.classification for item in report.items
    }


@pytest.mark.asyncio
async def test_ownership_readback_accepts_repository_dict_result(tmp_path):
    entry = _upload()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
    )
    original_acquire = system[5].acquire_upload_ownership

    async def acquire_as_dict(*args):
        document, acquired = await original_acquire(*args)
        return ({"id": document.id, **document.__dict__}, acquired)

    system[5].acquire_upload_ownership = acquire_as_dict
    result = await _reconciler(tmp_path, system).execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
    )
    assert result.outcome == "associated"


@pytest.mark.asyncio
async def test_complete_original_association_revalidates_and_is_idempotent(tmp_path):
    entry = _upload()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
    )
    window = FakeWindow()
    actions = _reconciler(tmp_path, system, window)
    result = await actions.execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
    )
    assert result.outcome == "associated"
    assert system[0].rows[0]["status"] == "pending"
    assert system[0].rows[0]["file_id"] == entry[1]["_id"]
    assert system[5].acquisitions == system[5].finalizations == 1
    assert len(window.revalidations) >= 2
    events = read_journal(tmp_path / "reconcile.jsonl")
    operation_results = [
        row for row in events if row["event"] == "candidate_operation_result"
    ]
    assert [row["operation"] for row in operation_results] == [
        "acquire_upload_ownership",
        "finalize_upload",
    ]
    assert len({row["run_id"] for row in events}) == 1
    again = await actions.execute(candidate, OfflineAction.ASSOCIATE_COMPLETE)
    assert again.outcome == "already_applied", again
    assert system[5].acquisitions == 1


@pytest.mark.asyncio
async def test_interrupted_after_ownership_preserves_original_and_blocks_retry(tmp_path):
    entry = _upload()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    candidate = next(
        item for item in (await system[4].scan_batch()).items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
    )

    async def interrupted_finalize(*_args):
        system[5].finalizations += 1
        raise TimeoutError("interrupted after ownership acquisition")

    system[5].finalize_upload = interrupted_finalize
    reconciler = _reconciler(tmp_path, system)
    result = await reconciler.execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
    )
    assert result.outcome == "ambiguous"
    original = await system[1].stat(entry[1]["_id"])
    assert original is not None
    # A fresh inventory cannot treat the leased uploading record as recoverable;
    # no retry can finalize or delete the already-owned original.
    fresh = next(
        (item for item in (await system[4].scan_batch()).items
         if item.classification is AnomalyClass.COMPLETE_RECOVERABLE),
        None,
    )
    assert fresh is None
    assert system[5].finalizations == 1
    assert await system[1].stat(entry[1]["_id"]) is not None


@pytest.mark.asyncio
async def test_finalize_ack_loss_is_resolved_by_readback_without_duplicate_write(tmp_path):
    entry = _upload()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
    )
    system[5].fail_finalize_after_write = True
    result = await _reconciler(tmp_path, system).execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
    )
    assert result.outcome == "already_applied"
    assert system[5].finalizations == 1
    assert system[0].rows[0]["file_id"] == entry[1]["_id"]


@pytest.mark.asyncio
async def test_changed_candidate_between_inventory_and_action_is_preserved(tmp_path):
    entry = _upload()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
    )
    system[0].rows[0]["status"] = "failed"
    result = await _reconciler(tmp_path, system).execute(
        candidate,
        OfflineAction.ASSOCIATE_COMPLETE,
        lease_until=datetime.now(timezone.utc) + timedelta(minutes=1),
    )
    assert result.outcome == "stale"
    assert system[5].acquisitions == 0
    assert system[0].rows[0]["file_id"] is None


@pytest.mark.asyncio
async def test_changed_partial_content_after_inspection_is_not_deleted(tmp_path):
    entry = _upload(content=b"short", length=5)
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
    )
    entry[1]["content"] = b"other"
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.DELETE_PARTIAL
    )
    assert result.outcome == "stale"
    assert system[1].deletes == []


@pytest.mark.asyncio
async def test_partial_cleanup_verifies_file_and_chunks_absent_and_is_idempotent(tmp_path):
    entry = _upload(content=b"short", length=5)
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
    )
    actions = _reconciler(tmp_path, system)
    result = await actions.execute(candidate, OfflineAction.DELETE_PARTIAL)
    assert result.outcome == "deleted_verified_absent", result
    assert await system[1].files.find_one({"_id": entry[1]["_id"]}) is None
    assert await system[1].chunks.find_one({"files_id": entry[1]["_id"]}) is None
    assert system[0].rows[0]["status"] == "uploading"
    again = await actions.execute(candidate, OfflineAction.DELETE_PARTIAL)
    assert again.outcome == "already_absent"
    assert system[1].deletes.count(entry[1]["_id"]) == 1


@pytest.mark.asyncio
async def test_partial_lost_delete_ack_is_resolved_by_physical_absence(tmp_path):
    entry = _upload(content=b"short", length=5)
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
    )
    system[1].fail_delete_after_removal = True
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.DELETE_PARTIAL
    )
    assert result.outcome == "deleted_verified_absent"
    assert system[1].deletes == [entry[1]["_id"]]
    assert system[0].rows[0]["status"] == "uploading"


@pytest.mark.asyncio
async def test_ambiguous_delete_with_residual_chunks_is_not_confirmed(tmp_path):
    entry = _upload(content=b"short", length=5)
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
    )
    system[1].leave_chunks_after_delete = True
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.DELETE_PARTIAL
    )
    assert result.outcome == "ambiguous"
    assert await system[1].chunks.find_one({"files_id": entry[1]["_id"]}) is not None
    assert system[0].rows[0]["status"] == "uploading"


@pytest.mark.asyncio
async def test_completed_cleanup_deletes_only_after_revalidation_and_confirms(tmp_path):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        (
            item
            for item in report.items
            if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
        ),
        None,
    )
    assert candidate is not None, report.to_dict()
    window = FakeWindow()
    result = await _reconciler(tmp_path, system, window).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "cleanup_confirmed", result
    assert system[0].rows[0]["original_cleanup_status"] == "completed"
    assert system[1].deletes == [entry[1]["_id"]]
    assert system[2].confirmations == 1
    assert window.revalidations


@pytest.mark.asyncio
async def test_lost_delete_ack_is_resolved_by_absence_but_lost_confirm_is_observed(
    tmp_path,
):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    system[1].fail_delete_after_removal = True
    system[2].fail_confirmation = True
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "confirmation_ambiguous", result
    assert await system[1].files.find_one({"_id": entry[1]["_id"]}) is None
    assert system[0].rows[0]["original_cleanup_status"] == "pending"


@pytest.mark.asyncio
async def test_lost_confirmation_ack_after_commit_is_resolved_without_retry(tmp_path):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    system[2].fail_confirmation_after_write = True
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "cleanup_confirmed"
    assert system[2].confirmations == 1
    assert system[1].deletes == [entry[1]["_id"]]
    assert system[0].rows[0]["original_cleanup_status"] == "completed"


@pytest.mark.asyncio
async def test_confirmation_readback_requires_exact_cycle_and_completed_timestamp(
    tmp_path,
):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    system[2].confirmation_mutation = lambda document: document.update(
        processing_cycle_id="different-cycle"
    )
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "confirmation_ambiguous"
    assert system[0].rows[0]["original_cleanup_status"] == "completed"


@pytest.mark.asyncio
async def test_restart_after_delete_confirms_absence_without_replaying_delete(tmp_path):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    first_report = await system[4].scan_batch()
    first_candidate = next(
        item for item in first_report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    first_window = FakeWindow()
    system[1].on_delete = lambda: setattr(first_window, "active", False)
    first_result = await _reconciler(tmp_path, system, first_window).execute(
        first_candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert first_result.outcome == "confirmation_ambiguous"
    assert system[1].deletes == [entry[1]["_id"]]
    assert system[0].rows[0]["original_cleanup_status"] == "pending"

    system[1].on_delete = None
    restarted_report = await system[4].scan_batch()
    pending_confirmation = next(
        item for item in restarted_report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    result = await _reconciler(tmp_path, system).execute(
        pending_confirmation, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "cleanup_confirmed"
    assert system[1].deletes == [entry[1]["_id"]]
    assert system[0].rows[0]["original_cleanup_status"] == "completed"


@pytest.mark.asyncio
async def test_completed_gridfs_identity_change_is_not_deleted(tmp_path):
    entry = _completed()
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    entry[1]["metadata"]["checksum"] = "f" * 64
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "stale"
    assert system[1].deletes == []


@pytest.mark.asyncio
async def test_absence_candidate_does_not_authorize_deleting_reappeared_file(tmp_path):
    entry = _completed()
    system = _system([entry[0]], [], [])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING
    )
    system[1].files.rows.append(entry[1])
    system[1].chunks.rows.append(entry[2])
    result = await _reconciler(tmp_path, system).execute(
        candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL
    )
    assert result.outcome == "stale"
    assert system[1].deletes == []
    assert await system[1].files.find_one({"_id": entry[1]["_id"]}) is not None


@pytest.mark.asyncio
async def test_failed_durable_intent_prevents_mutation(tmp_path):
    entry = _upload(content=b"short", length=5)
    system = _system([entry[0]], [entry[1]], [entry[2]])
    report = await system[4].scan_batch()
    candidate = next(
        item for item in report.items
        if item.classification is AnomalyClass.IDENTIFIABLE_PARTIAL
    )

    class FailedJournal:
        def append(self, *_args, **_kwargs):
            raise OSError("journal fsync failed")

    docs, gridfs, processing, cleanup, scanner, doc_repo = system
    reconciler = OfflineReconciler(
        scanner,
        documents=docs,
        document_repository=doc_repo,
        gridfs_repository=gridfs,
        gridfs_cleanup_repository=cleanup,
        processing_repository=processing,
        journal=FailedJournal(),
        window=FakeWindow(),
    )
    with pytest.raises(OSError, match="fsync"):
        await reconciler.execute(candidate, OfflineAction.DELETE_PARTIAL)
    assert gridfs.deletes == []
    assert docs.rows[0]["status"] == "uploading"


@pytest.mark.asyncio
async def test_shared_failed_unknown_and_expired_window_are_never_mutated(tmp_path):
    entry = _upload(content=b"short", length=5)
    second_doc = {"_id": ObjectId(), "status": "failed", "file_id": entry[1]["_id"]}
    third_doc = {"_id": ObjectId(), "status": "failed", "file_id": entry[1]["_id"]}
    system = _system(
        [entry[0], second_doc, third_doc],
        [entry[1]],
        [entry[2]],
    )
    report = await system[4].scan_batch()
    shared = next(
        item for item in report.items
        if item.classification is AnomalyClass.SHARED_REFERENCE
    )
    window = FakeWindow()
    window.active = False
    result = await _reconciler(tmp_path, system, window).execute(
        shared, OfflineAction.DELETE_PARTIAL
    )
    assert result.outcome == "rejected"
    assert system[1].deletes == []
    assert system[0].rows[0]["status"] == "uploading"


@pytest.mark.asyncio
async def test_failed_and_unknown_records_have_no_reconciliation_action(tmp_path):
    failed = {"_id": ObjectId(), "status": "failed", "file_id": None}
    legacy = {"_id": ObjectId(), "status": "legacy-finalized", "file_id": None}
    system = _system([failed, legacy])
    report = await system[4].scan_batch()
    candidates = [
        item for item in report.items
        if item.classification is AnomalyClass.HISTORICAL_OR_UNKNOWN
    ]
    assert len(candidates) == 2
    for candidate in candidates:
        result = await _reconciler(tmp_path, system).execute(
            candidate, OfflineAction.DELETE_PARTIAL
        )
        assert result.outcome == "rejected"
    assert system[0].writes == []
    assert system[1].deletes == []
