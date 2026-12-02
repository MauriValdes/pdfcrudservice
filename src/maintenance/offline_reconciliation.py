"""Isolated 6.10 inventory and reconciliation components.

This module is intentionally not imported by the API or any CLI entrypoint.
Mutations require the ephemeral capability returned by OfflineMaintenance;
inventory remains read-only and no persistent authorization is issued.
"""

from __future__ import annotations

import hashlib
import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Protocol
from uuid import uuid4

from bson import ObjectId

from src.maintenance.offline_maintenance import DurableJournal, Phase
from src.maintenance.original_cleanup_scanner import (
    CleanupClassification,
    OriginalCleanupScanner,
)
from src.maintenance.upload_scanner import (
    CandidateClassification,
    UploadCandidateScanner,
)
from src.repository.processing_repository import CleanupConfirmation

logger = logging.getLogger(__name__)


class AnomalyClass(StrEnum):
    ACTIVE_UPLOAD = "active_upload"
    COMPLETE_RECOVERABLE = "complete_recoverable"
    IDENTIFIABLE_PARTIAL = "identifiable_partial"
    AMBIGUOUS_WRITE = "ambiguous_write"
    UPLOAD_RESERVATION_WITHOUT_FILE = "upload_reservation_without_file"
    COMPLETED_CLEANUP_PENDING = "completed_cleanup_pending"
    FILE_WITHOUT_DOCUMENT = "file_without_document"
    CHUNKS_WITHOUT_METADATA = "chunks_without_metadata"
    SHARED_REFERENCE = "shared_reference"
    HISTORICAL_OR_UNKNOWN = "historical_or_unknown"


class OfflineAction(StrEnum):
    ASSOCIATE_COMPLETE = "associate_complete"
    DELETE_PARTIAL = "delete_partial"
    CLEAN_COMPLETED_ORIGINAL = "clean_completed_original"


@dataclass(frozen=True)
class InventoryItem:
    """Candidate with a redacted public representation and private action data."""

    candidate_id: str
    identity_hash: str
    classification: AnomalyClass
    resource: str
    reason: str
    _document_id: ObjectId | None = field(default=None, repr=False, compare=False)
    _file_id: ObjectId | None = field(default=None, repr=False, compare=False)
    _identity: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    def to_dict(self) -> dict[str, str]:
        return {
            "candidate_id": self.candidate_id,
            "identity_hash": self.identity_hash,
            "classification": self.classification.value,
            "resource": self.resource,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class InventoryReport:
    report_id: str
    generated_at: str
    scanned_documents: int
    scanned_files: int
    scanned_chunks: int
    items: tuple[InventoryItem, ...]

    def to_dict(self) -> dict[str, Any]:
        counts: dict[str, int] = {kind.value: 0 for kind in AnomalyClass}
        for item in self.items:
            counts[item.classification.value] += 1
        return {
            "report_id": self.report_id,
            "generated_at": self.generated_at,
            "scanned": {
                "documents": self.scanned_documents,
                "files": self.scanned_files,
                "chunks": self.scanned_chunks,
            },
            "counts": counts,
            "items": [item.to_dict() for item in self.items],
        }


@dataclass(frozen=True)
class ActionResult:
    candidate_id: str
    action: OfflineAction
    outcome: str
    reason: str


class OfflineWindowContract(Protocol):
    """Future 6.9 integration contract; no production implementation exists."""

    async def assert_active(self) -> None: ...
    async def revalidate(self, candidate: InventoryItem, operation: str) -> None: ...


class OfflineInventoryScanner:
    """Bounded, read-only inventory using the existing 6.7/6.8 inspectors."""

    _DOCUMENT_PROJECTION = {
        "_id": 1,
        "filename": 1,
        "status": 1,
        "checksum": 1,
        "size_bytes": 1,
        "upload_owner_id": 1,
        "upload_fencing_token": 1,
        "upload_lease_until": 1,
        "file_id": 1,
        "processing_cycle_id": 1,
        "completed_at": 1,
        "original_cleanup_status": 1,
        "content": 1,
        "page_count": 1,
        "original_deleted_at": 1,
    }
    _FILE_PROJECTION = {"_id": 1, "length": 1, "metadata": 1, "uploadDate": 1}
    _CHUNK_PROJECTION = {"_id": 1, "files_id": 1, "n": 1}
    _KNOWN_STATUSES = {"uploading", "pending", "processing", "completed", "failed"}

    def __init__(
        self,
        documents,
        gridfs_repository,
        processing_repository,
        gridfs_cleanup_repository,
        *,
        batch_size: int,
        max_upload_bytes: int | None = None,
    ):
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self.documents = documents
        self.gridfs = gridfs_repository
        self.processing = processing_repository
        self.cleanup = gridfs_cleanup_repository
        self.batch_size = batch_size
        self.upload_scanner = UploadCandidateScanner(
            documents, gridfs_repository, batch_size=batch_size,
            max_upload_bytes=max_upload_bytes,
        )
        self.cleanup_scanner = OriginalCleanupScanner(
            documents,
            processing_repository,
            gridfs_repository,
            gridfs_cleanup_repository,
            batch_size=batch_size,
        )
        self._after: dict[str, Any] = {"documents": None, "files": None, "chunks": None}
        self._has_after = {"documents": False, "files": False, "chunks": False}
        self._issued: dict[str, InventoryItem] = {}

    async def scan_batch(self) -> InventoryReport:
        """Read at most ``batch_size`` records from each collection; never mutate."""
        return await self._scan_batch(restart_on_empty=True)

    async def scan_all(self, *, max_items: int) -> InventoryReport:
        """Build one complete bounded-page inventory for individual approvals."""
        if isinstance(max_items, bool) or not isinstance(max_items, int) or max_items <= 0:
            raise ValueError("max_items must be a positive integer")
        self._after = {"documents": None, "files": None, "chunks": None}
        self._has_after = {"documents": False, "files": False, "chunks": False}
        exhausted = {"documents": False, "files": False, "chunks": False}
        issued: dict[str, InventoryItem] = {}
        scanned = {"documents": 0, "files": 0, "chunks": 0}
        self._issued = {}

        while True:
            report = await self._scan_batch(
                restart_on_empty=False,
                exhausted=exhausted,
            )
            for name in scanned:
                scanned[name] += getattr(report, f"scanned_{name}")
            issued.update((item.candidate_id, item) for item in report.items)
            if len(issued) > max_items:
                raise ValueError("offline inventory exceeds max_items")
            if not any(
                (report.scanned_documents, report.scanned_files, report.scanned_chunks)
            ):
                break

        self._issued = issued
        return InventoryReport(
            report_id=str(uuid4()),
            generated_at=datetime.now(timezone.utc).isoformat(),
            scanned_documents=scanned["documents"],
            scanned_files=scanned["files"],
            scanned_chunks=scanned["chunks"],
            items=tuple(sorted(issued.values(), key=lambda item: item.candidate_id)),
        )

    async def _scan_batch(self, *, restart_on_empty: bool, exhausted=None) -> InventoryReport:
        doc_rows = await self._read_batch(
            "documents",
            self.documents,
            self._DOCUMENT_PROJECTION,
            restart_on_empty=restart_on_empty,
            exhausted=exhausted,
        )
        file_collection = self.gridfs.db["fs.files"] if hasattr(self.gridfs, "db") else getattr(
            self.gridfs, "files", None
        )
        chunk_collection = self.gridfs.db["fs.chunks"] if hasattr(self.gridfs, "db") else getattr(
            self.gridfs, "chunks", None
        )
        if file_collection is None or chunk_collection is None:
            raise TypeError("GridFS adapter must expose fs.files and fs.chunks")
        file_rows = await self._read_batch(
            "files",
            file_collection,
            self._FILE_PROJECTION,
            restart_on_empty=restart_on_empty,
            exhausted=exhausted,
        )
        chunk_rows = await self._read_batch(
            "chunks",
            chunk_collection,
            self._CHUNK_PROJECTION,
            restart_on_empty=restart_on_empty,
            exhausted=exhausted,
        )

        self._issued = {}
        for document in doc_rows:
            await self._classify_document(document)

        for gridfs_file in file_rows:
            await self._classify_file(gridfs_file)

        seen_orphan_chunks: set[ObjectId] = set()
        for chunk in chunk_rows:
            file_id = chunk.get("files_id")
            if not isinstance(file_id, ObjectId) or file_id in seen_orphan_chunks:
                continue
            seen_orphan_chunks.add(file_id)
            if await file_collection.find_one({"_id": file_id}, {"_id": 1}) is None:
                count = await chunk_collection.count_documents({"files_id": file_id})
                self._add(
                    AnomalyClass.CHUNKS_WITHOUT_METADATA,
                    "gridfs_chunks",
                    "chunk_file_metadata_missing_preserve",
                    {"file_id": str(file_id), "chunk_count": count},
                    file_id=file_id,
                )

        items = tuple(sorted(self._issued.values(), key=lambda item: item.candidate_id))
        report = InventoryReport(
            report_id=str(uuid4()),
            generated_at=datetime.now(timezone.utc).isoformat(),
            scanned_documents=len(doc_rows),
            scanned_files=len(file_rows),
            scanned_chunks=len(chunk_rows),
            items=items,
        )
        logger.info(
            "Offline anomaly inventory: docs=%d files=%d chunks=%d candidates=%d",
            report.scanned_documents,
            report.scanned_files,
            report.scanned_chunks,
            len(items),
        )
        return report

    async def _read_batch(
        self, name, collection, projection, *, restart_on_empty, exhausted=None
    ):
        if exhausted is not None and exhausted[name]:
            return []
        after = self._after[name]
        query: dict[str, Any] = {}
        if self._has_after[name]:
            query["$expr"] = {"$gt": ["$_id", {"$literal": after}]}
        cursor = collection.find(query, projection).sort([("_id", 1)]).limit(self.batch_size)
        rows = await cursor.to_list(length=self.batch_size)
        if not rows and self._has_after[name] and restart_on_empty:
            self._after[name] = None
            self._has_after[name] = False
            rows = await collection.find({}, projection).sort([("_id", 1)]).limit(
                self.batch_size
            ).to_list(length=self.batch_size)
        elif not rows and exhausted is not None:
            exhausted[name] = True
        if rows:
            self._after[name] = rows[-1].get("_id")
            self._has_after[name] = True
        return rows

    async def _classify_document(self, document: dict[str, Any]) -> None:
        document_id = document.get("_id")
        status = document.get("status")
        if status == "uploading":
            item = await self._classify_upload(document)
            if item:
                self._issued[item.candidate_id] = item
            return
        if status == "completed" and document.get("original_cleanup_status") == "pending":
            result = await self.cleanup_scanner._inspect(document)
            absence_pending = await self._completed_absence_pending(document)
            if (
                result.classification is CleanupClassification.DEFERRED_OFFLINE
                or absence_pending
            ):
                identity = self._cleanup_identity(document)
                identity["physical_absence_pending"] = absence_pending
                if not absence_pending:
                    identity["gridfs_identity"] = _gridfs_identity(
                        await self.gridfs.stat(document["file_id"])
                    )
                self._add(
                    AnomalyClass.COMPLETED_CLEANUP_PENDING,
                    "document_original",
                    (
                        "completed_cleanup_absent_confirmation_pending"
                        if absence_pending
                        else "completed_original_pending_cleanup"
                    ),
                    identity,
                    document_id=document_id if isinstance(document_id, ObjectId) else None,
                    file_id=document.get("file_id"),
                )
            else:
                self._add(
                    AnomalyClass.AMBIGUOUS_WRITE,
                    "document_original",
                    f"completed_cleanup_{result.classification.value}:{result.reason}",
                    self._cleanup_identity(document),
                    document_id=document_id if isinstance(document_id, ObjectId) else None,
                    file_id=document.get("file_id"),
                )
            return
        if (
            not isinstance(status, str)
            or status not in self._KNOWN_STATUSES
            or status == "failed"
        ):
            self._add(
                AnomalyClass.HISTORICAL_OR_UNKNOWN,
                "document",
                "failed_or_historical_document_preserve",
                self._safe_doc_identity(document),
                document_id=document_id if isinstance(document_id, ObjectId) else None,
                file_id=document.get("file_id"),
            )
            return

        file_id = document.get("file_id")
        if isinstance(file_id, ObjectId):
            refs = await self._find_references(file_id, limit=2)
            if len(refs) > 1:
                self._add(
                    AnomalyClass.SHARED_REFERENCE,
                    "gridfs_file",
                    "multiple_document_references_preserve",
                    {"file_id": str(file_id), "documents": sorted(str(row["_id"]) for row in refs)},
                    document_id=document_id if isinstance(document_id, ObjectId) else None,
                    file_id=file_id,
                )

    async def _classify_upload(self, document: dict[str, Any]) -> InventoryItem | None:
        document_id = document.get("_id")
        if not isinstance(document_id, ObjectId):
            return self._add(
                AnomalyClass.AMBIGUOUS_WRITE,
                "document",
                "upload_document_identity_invalid_preserve",
                self._safe_doc_identity(document),
            )
        now = datetime.now(timezone.utc)
        base = await self.upload_scanner._classify(document, now)
        if base.classification is CandidateClassification.ACTIVE:
            return self._add(
                AnomalyClass.ACTIVE_UPLOAD,
                "document_upload",
                "live_upload_lease_preserve",
                self._upload_identity(document),
                document_id=document_id,
            )
        if base.classification is CandidateClassification.AMBIGUOUS:
            return self._add(
                AnomalyClass.AMBIGUOUS_WRITE,
                "document_upload",
                base.reason + "_preserve",
                self._upload_identity(document),
                document_id=document_id,
            )

        try:
            files = await self.gridfs.find_upload_files(str(document_id), limit=2)
        except Exception as error:
            return self._add(
                AnomalyClass.AMBIGUOUS_WRITE,
                "document_upload",
                f"gridfs_lookup_failed:{type(error).__name__}",
                self._upload_identity(document),
                document_id=document_id,
            )
        if not files:
            return self._add(
                AnomalyClass.UPLOAD_RESERVATION_WITHOUT_FILE,
                "document_upload",
                "preserve_reservation_for_same_checksum_post",
                self._upload_identity(document),
                document_id=document_id,
            )
        if len(files) != 1:
            return self._add(
                AnomalyClass.AMBIGUOUS_WRITE,
                "document_upload",
                "multiple_gridfs_files_for_upload_preserve",
                self._upload_identity(document),
                document_id=document_id,
            )
        gridfs_file = files[0]
        file_id = gridfs_file.get("_id")
        metadata = gridfs_file.get("metadata")
        expected_metadata = {
            "document_id": str(document_id),
            "checksum": document.get("checksum"),
            "upload_owner_id": document.get("upload_owner_id"),
            "upload_fencing_token": document.get("upload_fencing_token"),
        }
        identity = {
            **self._upload_identity(document),
            "file_id": str(file_id),
            "metadata": metadata if isinstance(metadata, dict) else None,
            "length": gridfs_file.get("length"),
        }
        if (
            not isinstance(file_id, ObjectId)
            or not isinstance(metadata, dict)
            or any(metadata.get(k) != v for k, v in expected_metadata.items())
            or isinstance(gridfs_file.get("length"), bool)
            or not isinstance(gridfs_file.get("length"), int)
            or gridfs_file["length"] < 0
        ):
            return self._add(
                AnomalyClass.AMBIGUOUS_WRITE,
                "gridfs_upload",
                "upload_file_identity_or_metadata_mismatch_preserve",
                identity,
                document_id=document_id,
                file_id=file_id if isinstance(file_id, ObjectId) else None,
            )

        # Reuse the established scanner's bounded GridFS metadata/checksum check
        # for the complete path. For a short file, stream again to distinguish a
        # verifiable identified partial from checksum/corruption ambiguity.
        inspected = await self.upload_scanner._inspect_abandoned_upload(document)
        if (
            inspected.classification is CandidateClassification.DEFERRED_OFFLINE
            and inspected.reason == "integrity_verified_writer_quiescence_unproven"
        ):
            identity["integrity"] = "sha256_verified"
            return self._add(
                AnomalyClass.COMPLETE_RECOVERABLE,
                "gridfs_upload",
                "identity_integrity_verified_exclusive_window_required",
                identity,
                document_id=document_id,
                file_id=file_id,
            )
        if gridfs_file["length"] < document.get("size_bytes", 0):
            try:
                count, digest = await self._hash_file(file_id, document["size_bytes"])
            except Exception:
                return self._add(
                    AnomalyClass.AMBIGUOUS_WRITE,
                    "gridfs_upload",
                    "partial_content_read_ambiguous_preserve",
                    identity,
                    document_id=document_id,
                    file_id=file_id,
                )
            if count == gridfs_file["length"] and count < document["size_bytes"]:
                identity.update({"observed_bytes": count, "observed_hash": digest})
                return self._add(
                    AnomalyClass.IDENTIFIABLE_PARTIAL,
                    "gridfs_upload",
                    "exact_owner_metadata_short_content_preserve_until_window",
                    identity,
                    document_id=document_id,
                    file_id=file_id,
                )
        identity["inspection_reason"] = inspected.reason
        return self._add(
            AnomalyClass.AMBIGUOUS_WRITE,
            "gridfs_upload",
            "content_or_integrity_not_unambiguously_classified_preserve",
            identity,
            document_id=document_id,
            file_id=file_id,
        )

    async def _hash_file(self, file_id: ObjectId, expected_size: int) -> tuple[int, str]:
        return await self.upload_scanner._hash_gridfs_content(
            file_id, expected_size, "0" * 64
        )

    async def _classify_file(self, gridfs_file: dict[str, Any]) -> None:
        file_id = gridfs_file.get("_id")
        if not isinstance(file_id, ObjectId):
            return
        refs = await self._find_references(file_id, limit=2)
        if len(refs) > 1:
            self._add(
                AnomalyClass.SHARED_REFERENCE,
                "gridfs_file",
                "multiple_document_references_preserve",
                {"file_id": str(file_id), "documents": sorted(str(row["_id"]) for row in refs)},
                file_id=file_id,
            )
            return
        if refs:
            doc = refs[0]
            if doc.get("status") == "uploading":
                # The document scanner emits the richer upload classification
                # when it is in this batch. Re-evaluate otherwise (keyset pages).
                await self._classify_upload(doc)
            elif (
                doc.get("status") == "completed"
                and doc.get("original_cleanup_status") == "pending"
            ):
                await self._classify_document(doc)
            elif (
                not isinstance(doc.get("status"), str)
                or doc.get("status") not in self._KNOWN_STATUSES
                or doc.get("status") == "failed"
            ):
                await self._classify_document(doc)
            return

        metadata = gridfs_file.get("metadata")
        document_id_value = metadata.get("document_id") if isinstance(metadata, dict) else None
        related_doc = None
        if isinstance(document_id_value, str) and ObjectId.is_valid(document_id_value):
            related_doc = await self.documents.find_one(
                {"_id": ObjectId(document_id_value)}, self._DOCUMENT_PROJECTION
            )
        if related_doc is not None and related_doc.get("status") == "uploading":
            await self._classify_upload(related_doc)
            return
        identity = {
            "file_id": str(file_id),
            "length": gridfs_file.get("length"),
            "metadata": metadata if isinstance(metadata, dict) else None,
            "related_document": str(related_doc["_id"]) if related_doc else None,
        }
        if related_doc is not None:
            self._add(
                AnomalyClass.HISTORICAL_OR_UNKNOWN,
                "gridfs_file",
                "unreferenced_file_points_to_existing_document_preserve",
                identity,
                document_id=related_doc.get("_id"),
                file_id=file_id,
            )
            return
        self._add(
            AnomalyClass.FILE_WITHOUT_DOCUMENT,
            "gridfs_file",
            "unreferenced_gridfs_file_preserve",
            identity,
            document_id=related_doc.get("_id") if related_doc else None,
            file_id=file_id,
        )

    async def _find_references(self, file_id: ObjectId, *, limit: int):
        return await self.documents.find({"file_id": file_id}, {"_id": 1, "status": 1}).limit(
            limit
        ).to_list(length=limit)

    async def _reinspect(self, candidate: InventoryItem) -> InventoryItem | None:
        if self._issued.get(candidate.candidate_id) is not candidate:
            return None
        doc_id = candidate._document_id
        if doc_id is None:
            return None
        document = await self.documents.find_one(
            {"_id": doc_id}, self._DOCUMENT_PROJECTION
        )
        if document is None:
            return None
        if candidate.classification in {
            AnomalyClass.COMPLETE_RECOVERABLE,
            AnomalyClass.IDENTIFIABLE_PARTIAL,
            AnomalyClass.ACTIVE_UPLOAD,
            AnomalyClass.AMBIGUOUS_WRITE,
            AnomalyClass.UPLOAD_RESERVATION_WITHOUT_FILE,
        }:
            try:
                return await self._classify_upload(document)
            finally:
                self._issued[candidate.candidate_id] = candidate
        if candidate.classification is AnomalyClass.COMPLETED_CLEANUP_PENDING:
            result = await self.cleanup_scanner._inspect(document)
            absence_pending = await self._completed_absence_pending(document)
            if (
                result.classification is not CleanupClassification.DEFERRED_OFFLINE
                and not absence_pending
            ):
                return None
            return self._make_item(
                AnomalyClass.COMPLETED_CLEANUP_PENDING,
                "document_original",
                (
                    "completed_cleanup_absent_confirmation_pending"
                    if absence_pending
                    else "completed_original_pending_cleanup"
                ),
                {
                    **self._cleanup_identity(document),
                    "physical_absence_pending": absence_pending,
                    **(
                        {}
                        if absence_pending
                        else {
                            "gridfs_identity": _gridfs_identity(
                                await self.gridfs.stat(candidate._file_id)
                            )
                        }
                    ),
                },
                document_id=doc_id,
                file_id=candidate._file_id,
            )

        return None

    async def _completed_absence_pending(self, document):
        file_id = document.get("file_id")
        document_id = document.get("_id")
        if (
            document.get("status") != "completed"
            or document.get("original_cleanup_status") != "pending"
            or not isinstance(file_id, ObjectId)
            or not isinstance(document_id, ObjectId)
        ):
            return False
        if not await self._gridfs_file_absent(file_id):
            return False
        try:
            return await self.processing.validate_original_cleanup_candidate(
                str(document_id),
                document.get("processing_cycle_id"),
                _aware_utc(document.get("completed_at")),
                file_id,
            )
        except Exception:
            return False

    async def _gridfs_file_absent(self, file_id):
        files = self.gridfs.db["fs.files"] if hasattr(self.gridfs, "db") else self.gridfs.files
        chunks = self.gridfs.db["fs.chunks"] if hasattr(self.gridfs, "db") else self.gridfs.chunks
        return (
            await files.find_one({"_id": file_id}, {"_id": 1}) is None
            and await chunks.find_one({"files_id": file_id}, {"_id": 1}) is None
        )


    @staticmethod
    def _upload_identity(document):
        lease = document.get("upload_lease_until")
        return {
            "document_id": str(document.get("_id")),
            "status": document.get("status"),
            "checksum": document.get("checksum"),
            "size_bytes": document.get("size_bytes"),
            "owner": document.get("upload_owner_id"),
            "fencing": document.get("upload_fencing_token"),
            "lease": lease.isoformat() if isinstance(lease, datetime) else None,
            "file_id": str(document.get("file_id")) if document.get("file_id") else None,
        }

    @staticmethod
    def _safe_doc_identity(document):
        return {
            "document_id": str(document.get("_id")),
            "status": document.get("status"),
            "file_id": str(document.get("file_id")) if document.get("file_id") else None,
        }

    @staticmethod
    def _cleanup_identity(document):
        completed_at = _normalize_millis(document.get("completed_at"))
        return {
            "document_id": str(document.get("_id")),
            "status": document.get("status"),
            "cycle_id": document.get("processing_cycle_id"),
            "completed_at": completed_at.isoformat() if isinstance(completed_at, datetime) else None,
            "file_id": str(document.get("file_id")) if document.get("file_id") else None,
            "checksum": document.get("checksum"),
            "size_bytes": document.get("size_bytes"),
            "cleanup_status": document.get("original_cleanup_status"),
        }

    def _add(
        self,
        classification,
        resource,
        reason,
        identity,
        *,
        document_id=None,
        file_id=None,
    ):
        item = self._make_item(
            classification,
            resource,
            reason,
            identity,
            document_id=document_id if isinstance(document_id, ObjectId) else None,
            file_id=file_id if isinstance(file_id, ObjectId) else None,
        )
        self._issued[item.candidate_id] = item
        return item

    @staticmethod
    def _make_item(
        classification,
        resource,
        reason,
        identity,
        *,
        document_id=None,
        file_id=None,
    ):
        canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), default=str)
        identity_hash = hashlib.sha256(canonical.encode()).hexdigest()
        candidate_id = hashlib.sha256(
            f"offline-reconcile-v1:{classification.value}:{resource}:{canonical}".encode()
        ).hexdigest()
        return InventoryItem(
            candidate_id=candidate_id,
            identity_hash=identity_hash,
            classification=classification,
            resource=resource,
            reason=reason,
            _document_id=document_id,
            _file_id=file_id,
            _identity=dict(identity),
        )


class OfflineReconciler:
    """Individually approved internal actions; not wired to a runtime entrypoint."""

    _ALLOWED = {
        AnomalyClass.COMPLETE_RECOVERABLE: OfflineAction.ASSOCIATE_COMPLETE,
        AnomalyClass.IDENTIFIABLE_PARTIAL: OfflineAction.DELETE_PARTIAL,
        AnomalyClass.COMPLETED_CLEANUP_PENDING: OfflineAction.CLEAN_COMPLETED_ORIGINAL,
    }

    def __init__(
        self,
        scanner: OfflineInventoryScanner,
        *,
        documents,
        document_repository,
        gridfs_repository,
        gridfs_cleanup_repository,
        processing_repository,
        window: OfflineWindowContract,
        journal: DurableJournal | None = None,
    ):
        self.scanner = scanner
        self.documents = documents
        self.document_repository = document_repository
        self.gridfs = gridfs_repository
        self.gridfs_cleanup = gridfs_cleanup_repository
        self.processing = processing_repository
        # A real OfflineWindow owns the durable run context and lock. Reject
        # accidental split-brain wiring; simple test contracts may omit these.
        window_journal = getattr(window, "journal", journal)
        window_run_id = getattr(window, "run_id", None)
        if journal is not None and window_journal is not journal:
            raise ValueError("reconciler journal must be owned by the offline window")
        if window_journal is None:
            raise ValueError("reconciler requires the offline window journal")
        self.journal = window_journal
        self.window = window
        self.run_id = window_run_id or str(uuid4())
        self._action_lock = getattr(window, "serialize_actions", lambda: None)()

    async def execute(
        self,
        candidate: InventoryItem,
        action: OfflineAction,
        *,
        lease_until: datetime | None = None,
    ) -> ActionResult:
        if self._ALLOWED.get(candidate.classification) is not action:
            return ActionResult(candidate.candidate_id, action, "rejected", "class/action mismatch")
        if self.scanner._issued.get(candidate.candidate_id) is not candidate:
            return ActionResult(candidate.candidate_id, action, "rejected", "candidate not from current inventory")
        try:
            if self._action_lock is not None:
                async with self._action_lock:
                    return await self._within_window(candidate, action, lease_until)
            return await self._within_window(candidate, action, lease_until)
        except (asyncio.CancelledError, TimeoutError):
            await self._revoke_window("reconciliation cancelled or timed out")
            raise

    async def _within_window(self, candidate, action, lease_until):
        remaining = getattr(self.window, "remaining_seconds", None)
        if remaining is not None:
            remaining = remaining() if callable(remaining) else remaining
            if remaining <= 0:
                await self._revoke_window("offline window expired before action")
                raise TimeoutError("offline window expired before mutation")
            task = asyncio.create_task(
                self._execute_approved(candidate, action, lease_until)
            )
            try:
                done, _ = await asyncio.wait({task}, timeout=remaining)
            except asyncio.CancelledError:
                task.cancel()
                task.add_done_callback(self._consume_task_result)
                await self._revoke_window("reconciliation cancelled; external outcome uncertain")
                raise
            if task not in done:
                task.cancel()
                task.add_done_callback(self._consume_task_result)
                await self._revoke_window("reconciliation timed out; external outcome uncertain")
                raise TimeoutError("offline reconciliation operation timed out")
            return task.result()
        return await self._execute_approved(candidate, action, lease_until)

    @staticmethod
    def _consume_task_result(task):
        if not task.cancelled():
            try:
                task.exception()
            except BaseException:
                pass

    async def _execute_approved(self, candidate, action, lease_until):
        await self.window.assert_active()
        if action is OfflineAction.ASSOCIATE_COMPLETE:
            return await self._associate(candidate, lease_until)
        if action is OfflineAction.DELETE_PARTIAL:
            return await self._delete_partial(candidate)
        if action is OfflineAction.CLEAN_COMPLETED_ORIGINAL:
            return await self._cleanup_completed(candidate)
        return ActionResult(candidate.candidate_id, action, "rejected", "unsupported action")

    async def _journal_intent(self, candidate, action, operation):
        await self._append_journal(
            "candidate_action_intent",
            candidate_id=candidate.candidate_id,
            candidate_hash=candidate.identity_hash,
            classification=candidate.classification.value,
            action=action.value,
            operation=operation,
        )

    async def _append_journal(self, event: str, **fields) -> None:
        try:
            self.journal.append(
                self.run_id, Phase.RECONCILE, event, **fields
            )
        except BaseException:
            await self._revoke_window("reconciliation journal failure")
            raise

    async def _revoke_window(self, reason: str) -> None:
        revoke = getattr(self.window, "revoke", None)
        if callable(revoke):
            await revoke(reason)

    async def _assert_window(self, candidate, operation):
        remaining = getattr(self.window, "remaining_seconds", None)
        if remaining is not None and (remaining() if callable(remaining) else remaining) <= 0:
            await self._revoke_window("offline window expired before mutation")
            raise TimeoutError("offline window expired before mutation")
        await self.window.assert_active()
        await self.window.revalidate(candidate, operation)
        await self.window.assert_active()

    async def _record_outcome(self, candidate, action, outcome, reason):
        await self._append_journal(
            "candidate_action_result",
            candidate_id=candidate.candidate_id,
            candidate_hash=candidate.identity_hash,
            action=action.value,
            outcome=outcome,
            reason=reason,
        )
        if "ambiguous" in outcome.lower():
            await self._revoke_window("ambiguous reconciliation action result")
        return ActionResult(candidate.candidate_id, action, outcome, reason)

    async def _record_operation_result(
        self, candidate, action, operation, outcome, reason
    ):
        await self._append_journal(
            "candidate_operation_result",
            candidate_id=candidate.candidate_id,
            candidate_hash=candidate.identity_hash,
            action=action.value,
            operation=operation,
            outcome=outcome,
            reason=reason,
        )
        if "ambiguous" in outcome.lower():
            await self._revoke_window("ambiguous reconciliation operation result")

    async def _associate(self, candidate, lease_until):
        current = await self.documents.find_one(
            {"_id": candidate._document_id}, self.scanner._DOCUMENT_PROJECTION
        )
        if (
            current
            and current.get("status") == "pending"
            and current.get("file_id") == candidate._file_id
        ):
            return await self._record_outcome(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "already_applied",
                "association observed after prior/ambiguous attempt",
            )
        now = datetime.now(timezone.utc)
        if (
            not isinstance(lease_until, datetime)
            or lease_until.tzinfo is None
            or lease_until.utcoffset() is None
            or _normalize_millis(_aware_utc(lease_until)) <= _normalize_millis(now)
        ):
            return ActionResult(
                candidate.candidate_id,
                OfflineAction.ASSOCIATE_COMPLETE,
                "rejected",
                "future UTC ownership lease required",
            )
        lease_until = _aware_utc(lease_until)
        reinspected = await self.scanner._reinspect(candidate)
        if reinspected is None or reinspected.candidate_id != candidate.candidate_id:
            return await self._record_outcome(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "stale",
                "candidate identity/integrity changed; preserved",
            )

        owner, fencing = str(uuid4()), str(uuid4())
        try:
            await self._journal_intent(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "acquire_upload_ownership"
            )
            reinspected = await self.scanner._reinspect(candidate)
            if reinspected is None or reinspected.candidate_id != candidate.candidate_id:
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "stale",
                    "candidate changed before ownership mutation",
                )
            if await self.scanner._find_references(candidate._file_id, limit=2):
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "rejected",
                    "file has a document reference; preserve shared artifact",
                )
            await self._assert_window(candidate, "acquire_upload_ownership")
            owned, acquired = await self.document_repository.acquire_upload_ownership(
                candidate._identity["checksum"], owner, fencing, lease_until
            )
        except Exception as error:
            observed = await self.documents.find_one(
                {"_id": candidate._document_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if observed and observed.get("status") == "pending" and observed.get("file_id") == candidate._file_id:
                await self._record_operation_result(
                    candidate,
                    OfflineAction.ASSOCIATE_COMPLETE,
                    "acquire_upload_ownership",
                    "association_already_observed",
                    "ambiguous write resolved by document read",
                )
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "already_applied",
                    "ambiguous ownership result resolved by durable document read",
                )
            if not (
                observed
                and observed.get("upload_owner_id") == owner
                and observed.get("upload_fencing_token") == fencing
                and observed.get("status") == "uploading"
                and _normalize_millis(observed.get("upload_lease_until"))
                == _normalize_millis(lease_until)
            ):
                await self._record_operation_result(
                    candidate,
                    OfflineAction.ASSOCIATE_COMPLETE,
                    "acquire_upload_ownership",
                    "ambiguous",
                    f"ownership unresolved:{type(error).__name__}",
                )
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "ambiguous",
                    f"ownership result unresolved:{type(error).__name__}",
                )
            owned, acquired = observed, True
            await self._record_operation_result(
                candidate,
                OfflineAction.ASSOCIATE_COMPLETE,
                "acquire_upload_ownership",
                "ownership_observed_after_ambiguous_ack",
                "current owner/fencing/lease match this attempt",
            )
        else:
            await self._record_operation_result(
                candidate,
                OfflineAction.ASSOCIATE_COMPLETE,
                "acquire_upload_ownership",
                "acquired" if acquired else "rejected",
                "atomic ownership result received",
            )
        if not acquired or owned is None:
            observed = await self.documents.find_one(
                {"_id": candidate._document_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if observed and observed.get("status") == "pending" and observed.get("file_id") == candidate._file_id:
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "already_applied",
                    "association observed after competing request",
                )
            return await self._record_outcome(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "stale",
                "ownership acquisition rejected; artifact preserved",
            )
        owned_id = (
            owned.get("id", owned.get("_id"))
            if isinstance(owned, dict)
            else getattr(owned, "id", None)
        )
        if isinstance(owned_id, ObjectId):
            owned_id = str(owned_id)
        if owned_id != str(candidate._document_id):
            await self._record_operation_result(
                candidate,
                OfflineAction.ASSOCIATE_COMPLETE,
                "acquire_upload_ownership",
                "ambiguous",
                "ownership response document identity mismatch",
            )
            return await self._record_outcome(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "ambiguous",
                "ownership returned a different document identity",
            )
        try:
            await self._journal_intent(
                candidate, OfflineAction.ASSOCIATE_COMPLETE, "finalize_upload"
            )
            observed = await self.documents.find_one(
                {"_id": candidate._document_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if not (
                observed
                and observed.get("status") == "uploading"
                and observed.get("upload_owner_id") == owner
                and observed.get("upload_fencing_token") == fencing
                and _normalize_millis(observed.get("upload_lease_until"))
                == _normalize_millis(lease_until)
                and observed.get("file_id") is None
            ):
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "stale",
                    "ownership changed before atomic finalization; file preserved",
                )
            if not await self._complete_file_still_matches(candidate):
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "ambiguous",
                    "GridFS identity/integrity changed before finalization",
                )
            if await self.scanner._find_references(candidate._file_id, limit=2):
                return await self._record_outcome(
                    candidate, OfflineAction.ASSOCIATE_COMPLETE, "rejected",
                    "file became shared before finalization",
                )
            await self._assert_window(candidate, "finalize_upload")
            finalized = await self.document_repository.finalize_upload(
                str(candidate._document_id), owner, fencing, candidate._file_id
            )
        except Exception as error:
            finalized = False
            final_error = type(error).__name__
        else:
            final_error = "conditional finalize rejected"
        observed = await self.documents.find_one(
            {"_id": candidate._document_id}, self.scanner._DOCUMENT_PROJECTION
        )
        if observed and observed.get("status") == "pending" and observed.get("file_id") == candidate._file_id:
            await self._record_operation_result(
                candidate,
                OfflineAction.ASSOCIATE_COMPLETE,
                "finalize_upload",
                "associated" if finalized else "association_observed_after_ambiguous_ack",
                "durable document read confirms exact pending file reference",
            )
            return await self._record_outcome(
                candidate,
                OfflineAction.ASSOCIATE_COMPLETE,
                "associated" if finalized else "already_applied",
                "atomic association observed durably",
            )
        await self._record_operation_result(
            candidate,
            OfflineAction.ASSOCIATE_COMPLETE,
            "finalize_upload",
            "ambiguous",
            f"{final_error}; exact pending reference not observed",
        )
        return await self._record_outcome(
            candidate, OfflineAction.ASSOCIATE_COMPLETE, "ambiguous",
            f"{final_error}; original preserved",
        )

    async def _complete_file_still_matches(self, candidate):
        files = await self.gridfs.find_upload_files(
            str(candidate._document_id), limit=2
        )
        if len(files) != 1:
            return False
        gridfs_file = files[0]
        metadata = gridfs_file.get("metadata")
        identity = candidate._identity
        if (
            gridfs_file.get("_id") != candidate._file_id
            or gridfs_file.get("length") != identity.get("length")
            or not isinstance(metadata, dict)
            or metadata != identity.get("metadata")
        ):
            return False
        count, digest = await self.scanner._hash_file(
            candidate._file_id, identity["size_bytes"]
        )
        return count == identity["size_bytes"] and digest == identity["checksum"]

    async def _delete_partial(self, candidate):
        file_id, doc_id = candidate._file_id, candidate._document_id
        if file_id is None or doc_id is None:
            return ActionResult(candidate.candidate_id, OfflineAction.DELETE_PARTIAL,
                                "rejected", "candidate lacks exact identity")
        if await self._file_absent(file_id):
            return await self._record_outcome(
                candidate, OfflineAction.DELETE_PARTIAL, "already_absent",
                "file metadata and chunks are absent; reservation preserved",
            )
        try:
            await self._journal_intent(candidate, OfflineAction.DELETE_PARTIAL, "delete_partial")
            reinspected = await self.scanner._reinspect(candidate)
            if reinspected is None or reinspected.candidate_id != candidate.candidate_id:
                return await self._record_outcome(
                    candidate, OfflineAction.DELETE_PARTIAL, "stale",
                    "partial identity changed; preserved",
                )
            refs = await self.scanner._find_references(file_id, limit=2)
            if refs:
                return await self._record_outcome(
                    candidate, OfflineAction.DELETE_PARTIAL, "rejected",
                    "shared or newly referenced file; preserved",
                )
            await self._assert_window(candidate, "delete_partial")
            if await self._file_absent(file_id):
                # Prior interrupted action: observe, do not replay deletion.
                deleted = True
            else:
                deleted = await self.gridfs_cleanup.delete_and_verify_absent(file_id)
        except Exception as error:
            deleted = False
            reason = f"delete outcome ambiguous:{type(error).__name__}"
        else:
            reason = "cleanup repository returned incomplete absence proof"
        absent = await self._file_absent(file_id)
        await self._record_operation_result(
            candidate,
            OfflineAction.DELETE_PARTIAL,
            "delete_partial",
            "verified_absent" if absent else "ambiguous",
            "metadata and chunks absent" if absent else reason,
        )
        if absent:
            return await self._record_outcome(
                candidate, OfflineAction.DELETE_PARTIAL, "deleted_verified_absent",
                "GridFS file metadata and chunks verified absent; reservation preserved",
            )
        return await self._record_outcome(
            candidate, OfflineAction.DELETE_PARTIAL, "ambiguous", reason,
        )

    async def _cleanup_completed(self, candidate):
        file_id, doc_id = candidate._file_id, candidate._document_id
        if file_id is None or doc_id is None:
            return ActionResult(candidate.candidate_id, OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                                "rejected", "candidate lacks exact identity")
        doc = await self.documents.find_one({"_id": doc_id}, self.scanner._DOCUMENT_PROJECTION)
        if (
            doc
            and doc.get("status") == "completed"
            and doc.get("original_cleanup_status") == "completed"
            and doc.get("file_id") == file_id
            and doc.get("processing_cycle_id")
            == candidate._identity["cycle_id"]
            and _normalize_millis(doc.get("completed_at"))
            == _normalize_millis(
                datetime.fromisoformat(candidate._identity["completed_at"])
            )
            and await self._file_absent(file_id)
        ):
            return await self._record_outcome(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "already_cleaned",
                "cleanup marker and physical absence observed",
            )
        try:
            await self._journal_intent(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "delete_completed_original"
            )
            reinspected = await self.scanner._reinspect(candidate)
            if reinspected is None or reinspected.candidate_id != candidate.candidate_id:
                return await self._record_outcome(
                    candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "stale",
                    "completed document identity/reference changed; preserved",
                )
            await self._assert_window(candidate, "delete_completed_original")
            if candidate._identity.get("physical_absence_pending"):
                if not await self._file_absent(file_id):
                    return await self._record_outcome(
                        candidate,
                        OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                        "ambiguous",
                        "file reappeared after absence candidate; deletion is not authorized",
                    )
                # Prior interrupted action: confirm only; never replay the delete.
                deleted = True
            else:
                observed_file = await self.gridfs.stat(file_id)
                if _gridfs_identity(observed_file) != candidate._identity.get(
                    "gridfs_identity"
                ):
                    return await self._record_outcome(
                        candidate,
                        OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                        "stale",
                        "GridFS metadata identity changed before deletion",
                    )
                latest_document = await self.documents.find_one(
                    {"_id": doc_id}, self.scanner._DOCUMENT_PROJECTION
                )
                if not await self._cleanup_identity_current(
                    latest_document, candidate
                ):
                    return await self._record_outcome(
                        candidate,
                        OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                        "stale",
                        "cycle, completion timestamp, file reference, or exclusivity changed before deletion",
                    )
                await self._assert_window(candidate, "delete_completed_original")
                deleted = await self.gridfs_cleanup.delete_and_verify_absent(file_id)
        except Exception as error:
            deleted = False
            delete_reason = f"delete outcome ambiguous:{type(error).__name__}"
        else:
            delete_reason = "physical absence was not verified"
        if not deleted and not await self._file_absent(file_id):
            return await self._record_outcome(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "ambiguous",
                delete_reason,
            )
        if not await self._file_absent(file_id):
            await self._record_operation_result(
                candidate,
                OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                "delete_completed_original",
                "ambiguous",
                delete_reason,
            )
            return await self._record_outcome(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "ambiguous",
                "GridFS file or chunks remain",
            )
        await self._record_operation_result(
            candidate,
            OfflineAction.CLEAN_COMPLETED_ORIGINAL,
            "delete_completed_original",
            "verified_absent",
            "GridFS metadata and chunks absent",
        )

        try:
            await self._journal_intent(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "confirm_original_cleanup"
            )
            current = await self.documents.find_one(
                {"_id": doc_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if not await self._cleanup_identity_current(current, candidate):
                return await self._record_outcome(
                    candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "stale",
                    "cleanup identity changed before confirmation",
                )
            if not await self._file_absent(file_id):
                return await self._record_outcome(
                    candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "ambiguous",
                    "GridFS metadata/chunks reappeared before confirmation",
                )
            await self._assert_window(candidate, "confirm_original_cleanup")
            confirmed = await self.processing.confirm_original_cleanup(
                str(doc_id),
                candidate._identity["cycle_id"],
                _aware_utc(current["completed_at"]),
                file_id,
                datetime.now(timezone.utc),
            )
        except Exception as error:
            observed = await self.documents.find_one(
                {"_id": doc_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if (
                observed
                and observed.get("status") == "completed"
                and observed.get("original_cleanup_status") == "completed"
                and observed.get("file_id") == file_id
                and observed.get("processing_cycle_id")
                == candidate._identity["cycle_id"]
                and _normalize_millis(observed.get("completed_at"))
                == _normalize_millis(
                    datetime.fromisoformat(candidate._identity["completed_at"])
                )
                and observed.get("original_deleted_at") is not None
                and await self._file_absent(file_id)
            ):
                await self._record_operation_result(
                    candidate,
                    OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                    "confirm_original_cleanup",
                    "confirmed_by_readback",
                    "durable completed marker observed after ambiguous acknowledgement",
                )
                return await self._record_outcome(
                    candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                    "cleanup_confirmed", "confirmation ambiguity resolved by durable read",
                )
            await self._record_operation_result(
                candidate,
                OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                "confirm_original_cleanup",
                "ambiguous",
                f"{type(error).__name__}; marker not observed",
            )
            return await self._record_outcome(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                "confirmation_ambiguous", f"{type(error).__name__}; file remains absent",
            )
        if confirmed in {CleanupConfirmation.CONFIRMED, CleanupConfirmation.ALREADY_CONFIRMED}:
            observed = await self.documents.find_one(
                {"_id": doc_id}, self.scanner._DOCUMENT_PROJECTION
            )
            if not (
                observed
                and observed.get("status") == "completed"
                and observed.get("original_cleanup_status") == "completed"
                and observed.get("file_id") == file_id
                and observed.get("processing_cycle_id")
                == candidate._identity["cycle_id"]
                and _normalize_millis(observed.get("completed_at"))
                == _normalize_millis(
                    datetime.fromisoformat(candidate._identity["completed_at"])
                )
                and observed.get("original_deleted_at") is not None
                and await self._file_absent(file_id)
            ):
                await self._record_operation_result(
                    candidate,
                    OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                    "confirm_original_cleanup",
                    "ambiguous_readback",
                    "exact cycle/completed_at/file_id marker not observed",
                )
                return await self._record_outcome(
                    candidate,
                    OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                    "confirmation_ambiguous",
                    "confirmation response did not match exact durable identity",
                )
            await self._record_operation_result(
                candidate,
                OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                "confirm_original_cleanup",
                "confirmed",
                confirmed.value,
            )
            return await self._record_outcome(
                candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL,
                "cleanup_confirmed", "absence verified and cleanup marker confirmed",
            )
        await self._record_operation_result(
            candidate,
            OfflineAction.CLEAN_COMPLETED_ORIGINAL,
            "confirm_original_cleanup",
            "stale",
            "conditional update did not confirm candidate",
        )
        return await self._record_outcome(
            candidate, OfflineAction.CLEAN_COMPLETED_ORIGINAL, "stale",
            "conditional cleanup confirmation rejected",
        )

    async def _cleanup_identity_current(self, document, candidate):
        if not (
            document
            and document.get("status") == "completed"
            and document.get("original_cleanup_status") == "pending"
            and document.get("processing_cycle_id") == candidate._identity["cycle_id"]
            and _normalize_millis(document.get("completed_at"))
            == _normalize_millis(
                datetime.fromisoformat(candidate._identity["completed_at"])
            )
            and document.get("file_id") == candidate._file_id
        ):
            return False
        return await self.processing.validate_original_cleanup_candidate(
            str(candidate._document_id),
            candidate._identity["cycle_id"],
            _aware_utc(document["completed_at"]),
            candidate._file_id,
        )

    async def _file_absent(self, file_id):
        files = self.gridfs.db["fs.files"] if hasattr(self.gridfs, "db") else self.gridfs.files
        chunks = self.gridfs.db["fs.chunks"] if hasattr(self.gridfs, "db") else self.gridfs.chunks
        file_record = await files.find_one({"_id": file_id}, {"_id": 1})
        chunk_record = await chunks.find_one({"files_id": file_id}, {"_id": 1})
        return file_record is None and chunk_record is None


def _aware_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError("MongoDB timestamp is missing or invalid")
    if value.tzinfo is None or value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return _normalize_millis(value)


def _normalize_millis(value: datetime | None) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.replace(microsecond=(value.microsecond // 1000) * 1000)


def _gridfs_identity(info: Any) -> dict[str, Any] | None:
    if info is None:
        return None
    file_id = getattr(info, "file_id", None)
    metadata = getattr(info, "metadata", None)
    length = getattr(info, "length", None)
    upload_date = getattr(info, "upload_date", None)
    if upload_date is None:
        upload_date = getattr(info, "uploadDate", None)
    return {
        "file_id": str(file_id) if isinstance(file_id, ObjectId) else None,
        "length": int(length) if isinstance(length, int) and not isinstance(length, bool) else None,
        "metadata": metadata if isinstance(metadata, dict) else None,
        "upload_date": (
            _normalize_millis(upload_date).isoformat()
            if isinstance(upload_date, datetime)
            else None
        ),
    }
