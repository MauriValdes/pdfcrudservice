"""Read-only integrity validation and explicit approval of an isolated restore."""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

from bson import ObjectId
from bson import BSON
from pymongo import ASCENDING

from src.repository.gridfs_repository import GridFSRepository
from src.maintenance.offline_maintenance import (
    DurableJournal, FileOperatorLock, Phase, read_journal,
)
from src.maintenance.backup_dump import _fsync_directory

_STATES = {"uploading", "pending", "processing", "completed", "failed"}
_DOC_INDEXES = {
    "checksum_unique": ([("checksum", ASCENDING)], True),
    "pending_jobs_idx": ([("status", ASCENDING), ("next_retry_at", ASCENDING),
                          ("created_at", ASCENDING)], False),
    "expired_leases_idx": ([("status", ASCENDING), ("lease_until", ASCENDING)], False),
}
_GRID_INDEXES = {
    "fs.files": {"filename_1_uploadDate_1": ([("filename", 1), ("uploadDate", 1)], False)},
    "fs.chunks": {"files_id_1_n_1": ([("files_id", 1), ("n", 1)], True)},
}


def _canonical_bson(value):
    """Sort mapping keys recursively while preserving every BSON value type."""
    if isinstance(value, dict):
        return {key: _canonical_bson(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [_canonical_bson(item) for item in value]
    return value


class RestoreValidationError(RuntimeError):
    pass


class RestoreValidationPreflight(Protocol):
    """Verify the actual connection used by the database and GridFS reader."""

    async def inspect(self, target: dict, *, db, gridfs_db) -> dict: ...


class RestoredMongoValidator:
    """Read-only validator.

    ``operator_lock_path`` must be the exact shared lock configured on
    ``IsolatedBackupRestore`` for this destination, not a report-specific lock.
    The preflight adapter receives the actual Motor database object and must
    verify its live client, endpoint, authenticated principal and read-only role.
    """
    def __init__(self, *, db, target: dict, allowlist: set[str],
                 evidence_path: str | Path, report_path: str | Path,
                 preflight: RestoreValidationPreflight, gridfs=None,
                 operator_lock_path: str | Path,
                 batch_size: int = 32, max_details: int = 500,
                 audit_journal_path: str | Path | None = None):
        if (isinstance(batch_size, bool) or not isinstance(batch_size, int)
                or batch_size <= 0 or isinstance(max_details, bool)
                or not isinstance(max_details, int) or max_details <= 0):
            raise ValueError("limits must be positive")
        self.db, self.target = db, dict(target)
        self.allowlist = frozenset(allowlist)
        self.evidence_path, self.report_path = Path(evidence_path), Path(report_path)
        self.audit_journal_path = Path(audit_journal_path or (str(report_path) + ".journal.jsonl"))
        self.operator_lock_path = Path(operator_lock_path)
        destination_lock = self.target.get("restore_lock_path")
        if (not isinstance(destination_lock, (str, Path))
                or Path(destination_lock).resolve() != self.operator_lock_path.resolve()):
            raise ValueError("operator lock must match the destination restore lock")
        restore_journal = self.evidence_path.with_suffix(
            self.evidence_path.suffix + ".journal.jsonl"
        )
        paths = [p.resolve() for p in (
            self.evidence_path, restore_journal, self.report_path,
            self.audit_journal_path, self.operator_lock_path,
        )]
        if len(set(paths)) != len(paths):
            raise ValueError("evidence, report, audit journal, and lock paths must be distinct")
        self.preflight = preflight
        self.gridfs = gridfs if gridfs is not None else GridFSRepository(db)
        if getattr(self.gridfs, "db", None) is not self.db:
            raise ValueError("GridFS reader must use the exact verified MongoDB database")
        self.batch_size, self.max_details = batch_size, max_details

    async def _verified_preflight(self):
        target = self.target
        if (target.get("instance_id") not in self.allowlist
                or target.get("database") != self.db.name
                or target.get("instance_id") == target.get("source_instance_id")):
            raise RestoreValidationError("restore destination identity rejected")
        details = await self.preflight.inspect(
            target, db=self.db, gridfs_db=self.gridfs.db
        )
        parsed = urlsplit(target.get("uri", ""))
        if parsed.scheme != "mongodb" or not parsed.username or not parsed.hostname:
            raise RestoreValidationError("read-only destination identity is invalid")
        endpoint = parsed.hostname or ""
        if parsed.port:
            endpoint += f":{parsed.port}"
        if (not isinstance(details, dict)
                or details.get("instance_id") != target["instance_id"]
                or details.get("database") != target["database"]
                or details.get("isolated") is not True
                or details.get("source_reachable") is not False
                or details.get("api_active") is not False
                or details.get("worker_active") is not False
                or details.get("maintenance_active") is not False
                or details.get("recovery_pending") is not False
                or details.get("authenticated_user") != parsed.username
                or details.get("read_only_role") is not True
                or details.get("effective_database") != self.db.name
                or details.get("effective_endpoint") != endpoint
                or details.get("effective_user") != parsed.username
                or details.get("effective_db") is not self.db
                or details.get("effective_gridfs_db") is not self.db
                or details.get("effective_client") is not self.db.client
                or details.get("endpoint") != endpoint):
            raise RestoreValidationError("post-restore isolation preflight failed")
        return details

    def _evidence(self):
        try:
            evidence = json.loads(self.evidence_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise RestoreValidationError("durable restore evidence unavailable") from error
        if (not isinstance(evidence, dict)
                or evidence.get("status") != "completed"
                or evidence.get("target_instance_id") != self.target.get("instance_id")
                or evidence.get("database") != self.target.get("database")
                or evidence.get("backup") != self.target.get("backup")
                or evidence.get("sha256") != self.target.get("backup_sha256")
                or not isinstance(evidence.get("restore_run_id"), str)
                or not evidence.get("restore_run_id")
                or evidence.get("processing_enabled") is not False
                or evidence.get("restore_lock_path") != str(self.operator_lock_path.resolve())
                or not re.fullmatch(r"[0-9a-f]{64}", str(evidence.get("sha256", "")))
                or not evidence.get("backup")):
            raise RestoreValidationError("restore evidence does not match destination")
        return evidence

    def _verified_restore_run(self, records, evidence):
        """Require a direct run-id in restore evidence and a unique latest terminal run."""
        run_id = evidence.get("restore_run_id")
        if not isinstance(run_id, str) or not run_id:
            return None
        starts = [record for record in records
                  if record.get("event") == "run_started"
                  and record.get("operation") == "isolated_restore"]
        if not starts or starts[-1].get("run_id") != run_id:
            return None
        matching_starts = [record for record in starts if record.get("run_id") == run_id]
        if len(matching_starts) != 1:
            return None
        completions = [record for record in records
                       if record.get("event") == "restore_completed"
                       and record.get("run_id") == run_id]
        if (len(completions) != 1
                or completions[0].get("target_instance_id") != self.target["instance_id"]
                or completions[0].get("database") != evidence.get("database")
                or completions[0].get("backup") != evidence.get("backup")
                or completions[0].get("backup_sha256") != evidence.get("sha256")
                or completions[0].get("sequence", -1)
                <= matching_starts[0].get("sequence", -1)):
            return None
        if any(record.get("run_id") == run_id and record.get("event") in {
            "restore_termination_unconfirmed", "restore_evidence_write_failed",
        } for record in records):
            return None
        return run_id

    async def validate(self) -> dict:
        lock = FileOperatorLock(self.operator_lock_path)
        lock.acquire()
        try:
            return await self._validate_locked()
        finally:
            lock.release()

    async def _validate_locked(self, *, persist=True) -> dict:
        started = time.monotonic()
        await self._verified_preflight()
        evidence = self._evidence()
        report = {
            "validation_id": uuid.uuid4().hex, "generated_at": datetime.now(timezone.utc).isoformat(),
            "instance_id": self.target["instance_id"], "database": self.target["database"],
            "backup": evidence["backup"], "backup_sha256": evidence["sha256"],
            "restore_run_id": None,
            "counts": {"documents": 0, "files": 0, "chunks": 0, "by_status": {}},
            "collections": {}, "indexes": {}, "anomaly_counts": {},
            "legitimate_pending": [], "details": [], "result": "complete",
            "eligible_for_approval": False, "processing_enabled": False,
        }

        def issue(code, classification="blocking", **context):
            counts = report["anomaly_counts"]
            counts[code] = counts.get(code, 0) + 1
            if len(report["details"]) < self.max_details:
                document_id = context.pop("_id", None)
                if document_id is not None:
                    context["document_ref"] = hashlib.sha256(
                        str(document_id).encode()
                    ).hexdigest()[:16]
                report["details"].append({"code": code, "class": classification, **context})

        inventory = hashlib.sha256()
        def inventory_add(kind, row):
            inventory.update(kind.encode())
            inventory.update(b"\0")
            inventory.update(BSON.encode(_canonical_bson(row)))
            inventory.update(b"\n")
        def pending(code):
            counts = report.setdefault("legitimate_pending_counts", {})
            counts[code] = counts.get(code, 0) + 1
            if sum(counts.values()) <= self.max_details:
                report["legitimate_pending"].append({"code": code})

        for name in ("processed_pdfs", "fs.files", "fs.chunks"):
            try:
                names = await self.db.list_collection_names()
                report["collections"][name] = name in names
                if name not in names:
                    issue("collection.missing_or_unreadable", collection=name)
            except Exception:
                report["collections"][name] = False
                issue("collection.missing_or_unreadable", collection=name)
        for name, expected in _DOC_INDEXES.items():
            await self._check_index(self.db["processed_pdfs"], name, *expected, report, issue)
        for collection_name, indexes in _GRID_INDEXES.items():
            for name, expected in indexes.items():
                await self._check_index(self.db[collection_name], name, *expected, report, issue)

        doc_projection = {
            "_id": 1, "status": 1, "checksum": 1, "size_bytes": 1,
            "file_id": 1, "worker_id": 1, "fencing_token": 1,
            "upload_owner_id": 1, "upload_fencing_token": 1,
            "upload_lease_until": 1,
            "processing_cycle_id": 1, "processing_cycle_started_at": 1,
            "lease_until": 1, "heartbeat_at": 1, "attempt_count": 1,
            "last_attempt_at": 1, "last_error": 1, "next_retry_at": 1,
            "failed_at": 1, "error_message": 1,
            "original_cleanup_status": 1,
            "original_deleted_at": 1, "filename": 1, "created_at": 1,
            "updated_at": 1, "completed_at": 1, "page_count": 1,
            "content": 1, "content_type": {"$type": "$content"},
            "correlation_id": 1, "processing_correlation_id": 1,
            "processing_cycle_history": 1,
        }
        file_projection = {"_id": 1, "filename": 1, "length": 1, "chunkSize": 1,
                           "metadata": 1, "uploadDate": 1}
        records = read_journal(self.evidence_path.with_suffix(self.evidence_path.suffix + ".journal.jsonl"))
        restore_run_id = self._verified_restore_run(records, evidence)
        if not restore_run_id:
            raise RestoreValidationError("restore execution journal is missing or incompatible")
        report["restore_run_id"] = restore_run_id

        async def inspect_file(doc, doc_id, fid, required):
            f = await self.db["fs.files"].find_one({"_id": fid}, file_projection)
            if f is None:
                if required:
                    review = (doc.get("status") == "completed"
                              and doc.get("original_cleanup_status") == "pending")
                    issue("gridfs.file_missing",
                          classification="review" if review else "blocking",
                          _id=str(doc_id))
                return
            if (doc.get("status") == "completed"
                    and isinstance(doc.get("original_deleted_at"), datetime)):
                issue("completed.original_present_after_cleanup", "review", _id=str(doc_id))
            metadata = f.get("metadata")
            if (not isinstance(metadata, dict)
                    or metadata.get("document_id") != str(doc_id)
                    or metadata.get("checksum") != doc.get("checksum")):
                issue("gridfs.metadata_mismatch", _id=str(doc_id))
            if isinstance(metadata, dict) and doc.get("status") == "uploading":
                for owner_field in ("upload_owner_id", "upload_fencing_token"):
                    expected_owner = doc.get(owner_field)
                    if expected_owner is not None and metadata.get(owner_field) != expected_owner:
                        issue("gridfs.metadata_mismatch", _id=str(doc_id))
            if f.get("filename") != doc.get("filename"):
                issue("gridfs.filename_mismatch", _id=str(doc_id))
            if (isinstance(f.get("length"), bool) or not isinstance(f.get("length"), int)
                    or isinstance(f.get("chunkSize"), bool)
                    or not isinstance(f.get("chunkSize"), int)
                    or f.get("chunkSize") <= 0
                    or not isinstance(f.get("uploadDate"), datetime)):
                issue("gridfs.invalid_file_dimensions", _id=str(doc_id))
            if f.get("length") != doc.get("size_bytes"):
                issue("gridfs.length_mismatch", _id=str(doc_id))
            refs = await self.db["processed_pdfs"].count_documents({"file_id": fid}, limit=2)
            if refs > 1:
                issue("gridfs.multiple_document_references", _id=str(doc_id))
            metadata_matches = await self.db["fs.files"].find(
                {"metadata.document_id": str(doc_id)}, {"_id": 1}
            ).limit(2).to_list(length=2)
            if len(metadata_matches) > 1:
                issue("gridfs.multiple_metadata_references", _id=str(doc_id))
            digest, length = hashlib.sha256(), 0
            try:
                async for block in self.gridfs.iter_read_chunks(fid, block_size=65536):
                    if not isinstance(block, bytes) or not block or len(block) > 65536:
                        raise ValueError("invalid GridFS read block")
                    digest.update(block)
                    length += len(block)
                if length != f.get("length"):
                    issue("gridfs.content_length_mismatch", _id=str(doc_id))
                if digest.hexdigest() != doc.get("checksum"):
                    issue("gridfs.content_checksum_mismatch", _id=str(doc_id))
            except Exception:
                report["result"] = "incomplete"
                issue("gridfs.content_read_failed", classification="review", _id=str(doc_id))

        expected_docs = None
        try:
            expected_docs = await self.db["processed_pdfs"].count_documents({})
            async for doc in self._iter(self.db["processed_pdfs"], doc_projection):
                report["counts"]["documents"] += 1
                inventory_add("document", doc)
                status = doc.get("status")
                status_bucket = status if isinstance(status, str) and status in _STATES else "invalid"
                report["counts"]["by_status"][status_bucket] = report["counts"]["by_status"].get(status_bucket, 0) + 1
                if not isinstance(doc.get("_id"), ObjectId):
                    issue("document.invalid_id")
                    continue
                if not isinstance(status, str) or status not in _STATES:
                    issue("document.invalid_status", _id=str(doc.get("_id")))
                    continue
                if not isinstance(doc.get("filename"), str):
                    issue("document.invalid_filename", _id=str(doc.get("_id")))
                for date_field in ("created_at", "updated_at"):
                    if not isinstance(doc.get(date_field), datetime):
                        issue("document.invalid_date", field=date_field, _id=str(doc.get("_id")))
                for date_field in (
                    "upload_lease_until", "lease_until", "heartbeat_at",
                    "processing_cycle_started_at", "last_attempt_at",
                    "next_retry_at", "completed_at", "failed_at",
                    "original_deleted_at",
                ):
                    value = doc.get(date_field)
                    if value is not None and not isinstance(value, datetime):
                        issue("document.invalid_date", field=date_field, _id=str(doc.get("_id")))
                if not isinstance(doc.get("checksum"), str) or not re.fullmatch(r"[0-9a-f]{64}", doc["checksum"]):
                    issue("document.invalid_checksum", _id=str(doc.get("_id")))
                size = doc.get("size_bytes")
                if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
                    issue("document.invalid_size", _id=str(doc.get("_id")))
                attempts = doc.get("attempt_count", 0)
                if isinstance(attempts, bool) or not isinstance(attempts, int) or not 0 <= attempts <= 5:
                    issue("document.invalid_attempt_count", _id=str(doc.get("_id")))
                for field in ("worker_id", "fencing_token", "processing_cycle_id",
                              "upload_owner_id", "upload_fencing_token"):
                    if doc.get(field) is not None and (
                        not isinstance(doc[field], str) or not doc[field]
                    ):
                        issue("document.invalid_ownership_field", field=field,
                              _id=str(doc.get("_id")))
                for field in ("last_error", "error_message"):
                    if doc.get(field) is not None and not isinstance(doc[field], str):
                        issue("document.invalid_error_field", field=field, _id=str(doc.get("_id")))
                if doc.get("next_retry_at") is not None and not isinstance(doc["next_retry_at"], datetime):
                    issue("document.invalid_retry_date", _id=str(doc.get("_id")))
                if doc.get("file_id") is not None and not isinstance(doc.get("file_id"), ObjectId):
                    issue("document.invalid_gridfs_reference", _id=str(doc.get("_id")))
                history = doc.get("processing_cycle_history")
                if history is not None and not isinstance(history, list):
                    issue("document.invalid_cycle_history", _id=str(doc.get("_id")))
                elif isinstance(history, list):
                    for entry in history:
                        if not isinstance(entry, dict):
                            issue("document.invalid_cycle_history", _id=str(doc.get("_id")))
                            break
                        if any(entry.get(field) is not None and not isinstance(entry[field], datetime)
                               for field in ("processing_cycle_started_at", "last_attempt_at",
                                             "completed_at", "failed_at")):
                            issue("document.invalid_cycle_history", _id=str(doc.get("_id")))
                            break
                        if any(entry.get(field) is not None and not isinstance(entry[field], str)
                               for field in ("processing_cycle_id", "status", "last_error",
                                             "correlation_id", "processing_correlation_id")):
                            issue("document.invalid_cycle_history", _id=str(doc.get("_id")))
                            break
                        history_attempts = entry.get("attempt_count")
                        if (history_attempts is not None
                                and (isinstance(history_attempts, bool)
                                     or not isinstance(history_attempts, int)
                                     or history_attempts < 0)):
                            issue("document.invalid_cycle_history", _id=str(doc.get("_id")))
                            break
                if status in {"pending", "processing"} and not isinstance(doc.get("file_id"), ObjectId):
                    issue("document.required_original_missing", _id=str(doc.get("_id")))
                if status == "uploading" and doc.get("file_id") is None:
                    issue("uploading.recoverable_reservation", "review")
                elif status == "uploading":
                    issue("uploading.file_reference_unexpected", "review")
                if status == "processing":
                    if (not all(isinstance(doc.get(k), str) and doc[k] for k in
                                ("worker_id", "fencing_token", "processing_cycle_id"))
                            or not isinstance(doc.get("lease_until"), datetime)
                            or not isinstance(doc.get("heartbeat_at"), datetime)
                            or not isinstance(doc.get("processing_cycle_started_at"), datetime)):
                        issue("processing.invalid_ownership", _id=str(doc.get("_id")))
                    elif (doc["lease_until"].replace(tzinfo=timezone.utc)
                          if doc["lease_until"].tzinfo is None else doc["lease_until"]) < datetime.now(timezone.utc):
                        pending("processing.expired_lease_recoverable")
                if status == "completed":
                    page_count = doc.get("page_count")
                    if (doc.get("content_type") != "string"
                            or isinstance(page_count, bool)
                            or not isinstance(page_count, int) or page_count < 0
                            or not isinstance(doc.get("completed_at"), datetime)):
                        issue("completed.invalid_result", "review", _id=str(doc.get("_id")))
                if status == "failed":
                    if (not isinstance(doc.get("failed_at"), datetime)
                            or not isinstance(doc.get("last_error"), str)
                            or not isinstance(doc.get("error_message"), str)):
                        issue("failed.invalid_failure_record", _id=str(doc.get("_id")))
                    elif (doc.get("last_error") in {"attempts_exhausted", "cycle_window_exhausted"}
                          and (not isinstance(doc.get("processing_cycle_id"), str)
                               or not doc.get("processing_cycle_id")
                               or not isinstance(doc.get("processing_cycle_started_at"), datetime))):
                        issue("failed.invalid_cycle_contract", _id=str(doc.get("_id")))
                    elif doc.get("file_id") is None and doc.get("last_error") != "pdf_original_missing":
                        issue("failed.original_reference_missing", "review", _id=str(doc.get("_id")))
                    elif doc.get("file_id") is None:
                        pending("failed.original_missing_recorded")
                    elif doc.get("last_error") == "pdf_original_missing":
                        pending("failed.original_missing_recorded")
                cleanup_status = doc.get("original_cleanup_status")
                if cleanup_status not in (None, "pending", "completed"):
                    issue("document.invalid_cleanup_status", _id=str(doc.get("_id")))
                if status == "completed" and doc.get("file_id") is None:
                    if doc.get("original_cleanup_status") == "pending":
                        issue("completed.cleanup_reference_ambiguous", "review")
                    elif ("file_id" not in doc and doc.get("original_cleanup_status") is None
                          and doc.get("original_deleted_at") is None):
                        pending("completed.historical_without_gridfs")
                    else:
                        issue("completed.original_absent_without_evidence", "review")
                elif status == "completed" and doc.get("original_cleanup_status") == "pending":
                    pending("completed.cleanup_pending")
                elif (status == "completed" and doc.get("original_cleanup_status") == "completed"
                      and isinstance(doc.get("original_deleted_at"), datetime)):
                    pending("completed.original_cleaned")
                fid = doc.get("file_id")
                required = status in {"pending", "processing"} or (
                    status == "failed" and fid is not None
                    and doc.get("last_error") != "pdf_original_missing") or (
                    status == "completed" and doc.get("original_cleanup_status") == "pending"
                    and fid is not None) or (
                    status == "completed" and isinstance(fid, ObjectId)
                    and not (doc.get("original_cleanup_status") == "completed"
                             and isinstance(doc.get("original_deleted_at"), datetime)))
                if isinstance(fid, ObjectId):
                    await inspect_file(doc, doc["_id"], fid, required)
                elif required:
                    issue("gridfs.reference_missing", _id=str(doc.get("_id")))
        except Exception:
            report["result"] = "incomplete"
            issue("inspection.read_failed")
        if expected_docs is None or report["counts"]["documents"] != expected_docs:
            report["result"] = "incomplete"
            issue("inspection.coverage_mismatch", collection="processed_pdfs")

        expected_files = None
        try:
            expected_files = await self.db["fs.files"].count_documents({})
            async for f in self._iter(self.db["fs.files"], file_projection):
                report["counts"]["files"] += 1
                inventory_add("file", f)
                references = await self.db["processed_pdfs"].count_documents({"file_id": f["_id"]}, limit=2)
                if references == 0:
                    issue("gridfs.orphan_file", classification="review")
                digest, actual_length = hashlib.sha256(), 0
                try:
                    async for block in self.gridfs.iter_read_chunks(f["_id"], block_size=65536):
                        if not isinstance(block, bytes) or not block or len(block) > 65536:
                            raise ValueError("invalid GridFS read block")
                        digest.update(block)
                        actual_length += len(block)
                    if actual_length != f.get("length"):
                        issue("gridfs.content_length_mismatch")
                    metadata = f.get("metadata")
                    expected_checksum = metadata.get("checksum") if isinstance(metadata, dict) else None
                    if isinstance(expected_checksum, str) and digest.hexdigest() != expected_checksum:
                        issue("gridfs.content_checksum_mismatch")
                except Exception:
                    report["result"] = "incomplete"
                    issue("gridfs.content_read_failed", classification="review")
            # Validate each file's sequence in a bounded cursor, then scan the
            # global chunk collection by _id for dangling references.
            async for f in self._iter(self.db["fs.files"], file_projection):
                file_id = f["_id"]
                size, chunk_size = f.get("length"), f.get("chunkSize")
                if (isinstance(size, bool) or not isinstance(size, int) or size < 0
                        or isinstance(chunk_size, bool) or not isinstance(chunk_size, int)
                        or chunk_size <= 0):
                    issue("gridfs.invalid_file_dimensions")
                    continue
                expected_count = (size + chunk_size - 1) // chunk_size
                expected_n = 0
                cursor = self.db["fs.chunks"].find(
                    {"files_id": file_id}, {"_id": 1, "n": 1, "data": 1}
                ).sort([("n", 1)]).batch_size(self.batch_size)
                async for chunk in cursor:
                    n = chunk.get("n")
                    if isinstance(n, bool) or not isinstance(n, int) or n != expected_n:
                        issue("gridfs.chunk_sequence_mismatch")
                    data = chunk.get("data")
                    wanted = min(chunk_size, max(0, size - expected_n * chunk_size))
                    if not isinstance(data, (bytes, bytearray)) or len(data) != wanted:
                        issue("gridfs.chunk_length_mismatch")
                    expected_n += 1
                if expected_n != expected_count:
                    issue("gridfs.chunk_count_mismatch")

            chunk_projection = {"_id": 1, "files_id": 1, "n": 1, "data": 1}
            async for c in self._iter(self.db["fs.chunks"], chunk_projection):
                report["counts"]["chunks"] += 1
                inventory_add("chunk", c)
                fid, n = c.get("files_id"), c.get("n")
                f = await self.db["fs.files"].find_one({"_id": fid}, file_projection)
                if f is None:
                    issue("gridfs.orphan_chunk")
                elif isinstance(n, bool) or not isinstance(n, int) or n < 0:
                    issue("gridfs.invalid_chunk_sequence")
        except Exception:
            report["result"] = "incomplete"
            issue("inspection.read_failed")
        if expected_files is None or report["counts"]["files"] != expected_files:
            report["result"] = "incomplete"
            issue("inspection.coverage_mismatch", collection="fs.files")
        try:
            expected_chunks = await self.db["fs.chunks"].count_documents({})
        except Exception:
            expected_chunks = None
        if expected_chunks is None or report["counts"]["chunks"] != expected_chunks:
            report["result"] = "incomplete"
            issue("inspection.coverage_mismatch", collection="fs.chunks")

        report["duration_seconds"] = time.monotonic() - started
        report["inventory_sha256"] = inventory.hexdigest()
        report["eligible_for_approval"] = (
            report["result"] == "complete" and not report["anomaly_counts"]
        )
        report["report_sha256"] = self._report_hash(report)
        await self._verified_preflight()
        if persist:
            self._persist(report)
            DurableJournal(self.audit_journal_path).append(
                report["validation_id"], Phase.PREFLIGHT, "restore_validation_completed",
                restore_run_id=restore_run_id, instance_id=report["instance_id"],
                database=report["database"], backup=report["backup"],
                backup_sha256=report["backup_sha256"], report_sha256=report["report_sha256"],
                inventory_sha256=report["inventory_sha256"], result=report["result"],
                eligible_for_approval=report["eligible_for_approval"],
                processing_enabled=False,
            )
        return report

    async def _iter(self, collection, projection=None, *, sort=None):
        last = None
        while True:
            query = {} if last is None else {"_id": {"$gt": last}}
            cursor = collection.find(query, projection).sort(sort or [("_id", 1)]).limit(self.batch_size).batch_size(self.batch_size)
            batch = await cursor.to_list(length=self.batch_size)
            if not batch:
                break
            for row in batch:
                yield row
            last = batch[-1]["_id"]

    async def _check_index(self, collection, name, keys, unique, report, issue):
        try:
            indexes = await collection.list_indexes().to_list(length=100)
            found = next((i for i in indexes if i.get("name") == name), None)
            ok = (found is not None
                  and list(found.get("key", {}).items()) == keys
                  and bool(found.get("unique", False)) == unique
                  and found.get("sparse", False) is False
                  and "partialFilterExpression" not in found
                  and "expireAfterSeconds" not in found
                  and "collation" not in found)
        except Exception as error:
            report["indexes"][f"{collection.name}.{name}"] = None
            code = getattr(error, "code", None)
            issue(
                "index.inspection_failed",
                collection=collection.name,
                index=name,
                error_type=type(error).__name__,
                **({"error_code": code} if type(code) is int else {}),
            )
            return
        report["indexes"][f"{collection.name}.{name}"] = ok
        if not ok:
            issue("index.missing_or_incompatible", collection=collection.name, index=name)

    @staticmethod
    def _report_hash(report):
        data = dict(report); data.pop("report_sha256", None)
        return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def _persist(self, report):
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        temp = self.report_path.with_name(
            self.report_path.name + "." + uuid.uuid4().hex + ".tmp"
        )
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(report, stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp, self.report_path)
            _fsync_directory(self.report_path.parent)
        finally:
            temp.unlink(missing_ok=True)

    async def approve(self, validation_id: str, *, confirmation: str) -> dict:
        lock = FileOperatorLock(self.operator_lock_path)
        lock.acquire()
        try:
            return await self._approve_locked(validation_id, confirmation=confirmation)
        finally:
            lock.release()

    async def _approve_locked(self, validation_id: str, *, confirmation: str) -> dict:
        await self._verified_preflight()
        evidence = self._evidence()
        try:
            report = json.loads(self.report_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise RestoreValidationError("validation report unavailable") from error
        expected = f"APPROVE {report.get('instance_id')}/{report.get('database')} {report.get('backup_sha256')} {validation_id}"
        try:
            journal = read_journal(self.audit_journal_path)
        except Exception as error:
            raise RestoreValidationError("validation journal is not verifiable") from error
        completion = next((r for r in reversed(journal)
                           if r.get("event") == "restore_validation_completed"
                           and r.get("run_id") == validation_id), None)
        if (report.get("validation_id") != validation_id
                or report.get("report_sha256") != self._report_hash(report)
                or report.get("eligible_for_approval") is not True
                or report.get("processing_enabled") is not False
                or report.get("result") != "complete"
                or report.get("anomaly_counts")
                or confirmation != expected
                or report.get("instance_id") != self.target.get("instance_id")
                or report.get("database") != self.target.get("database")
                or completion is None
                or completion.get("report_sha256") != self._report_hash(report)
                or completion.get("backup_sha256") != evidence.get("sha256")
                or completion.get("restore_run_id") != report.get("restore_run_id")
                or completion.get("result") != "complete"
                or completion.get("eligible_for_approval") is not True
                or completion.get("instance_id") != report.get("instance_id")
                or completion.get("database") != report.get("database")
                or completion.get("backup") != report.get("backup")
                or completion.get("processing_enabled") is not False
                or completion.get("inventory_sha256") != report.get("inventory_sha256")):
            raise RestoreValidationError("approval rejected")
        if (report.get("backup") != evidence.get("backup")
                or report.get("backup_sha256") != evidence.get("sha256")):
            raise RestoreValidationError("approval evidence mismatch")
        current = await self._validate_locked(persist=False)
        if (current.get("result") != "complete"
                or not current.get("eligible_for_approval")
                or current.get("inventory_sha256") != report.get("inventory_sha256")
                or current.get("instance_id") != report.get("instance_id")
                or current.get("backup_sha256") != report.get("backup_sha256")
                or current.get("restore_run_id") != report.get("restore_run_id")):
            raise RestoreValidationError("restored data changed or no longer validates")
        await self._verified_preflight()
        DurableJournal(self.audit_journal_path).append(
            validation_id, Phase.PREFLIGHT, "restore_validation_approved",
            report_sha256=self._report_hash(report), instance_id=report["instance_id"],
            database=report["database"], backup=report["backup"],
            backup_sha256=report["backup_sha256"], processing_enabled=False,
        )
        return {"status": "approved_for_manual_resume", "validation_id": validation_id,
                "instance_id": report["instance_id"], "database": report["database"],
                "backup": report["backup"], "backup_sha256": report["backup_sha256"],
                "processing_enabled": False}
