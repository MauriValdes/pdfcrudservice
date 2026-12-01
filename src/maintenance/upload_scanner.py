"""Bounded, fair, report-only inspection of documents with uploading status."""

import hashlib
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from bson import ObjectId

logger = logging.getLogger(__name__)


class CandidateClassification(str, Enum):
    ACTIVE = "active"
    POTENTIALLY_ABANDONED = "potentially_abandoned"
    AMBIGUOUS = "ambiguous"


@dataclass(frozen=True)
class UploadCandidate:
    """Safe summary: deliberately excludes IDs, checksums, owners and tokens."""

    classification: CandidateClassification
    reason: str
    document_ref: str


class UploadCandidateScanner:
    """Select a rotating, deterministic batch and classify it without writes."""

    _PROJECTION = {
        "_id": 1,
        "status": 1,
        "checksum": 1,
        "size_bytes": 1,
        "upload_owner_id": 1,
        "upload_fencing_token": 1,
        "upload_lease_until": 1,
        "file_id": 1,
    }

    def __init__(self, documents, gridfs, *, batch_size: int):
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size <= 0
        ):
            raise ValueError("batch_size must be a positive integer")
        self._documents = documents
        self._gridfs = gridfs
        self._batch_size = batch_size
        self._after_id: Any = None
        self._has_after_id = False

    async def scan_batch(self, *, now: datetime | None = None) -> list[UploadCandidate]:
        """Read at most one batch, advancing a keyset cursor and wrapping fairly."""
        observed_at = now or datetime.now(timezone.utc)
        if observed_at.tzinfo is None or observed_at.utcoffset() is None:
            raise ValueError("now must be timezone-aware")

        query: dict[str, Any] = {"status": "uploading"}
        if self._has_after_id:
            # $expr applies BSON's total type ordering. A normal {_id: {$gt: x}}
            # type-brackets comparisons and can skip IDs of another BSON type.
            # $literal prevents a cursor string beginning with '$' becoming a
            # field-path expression; it also preserves BSON null as a value.
            query["$expr"] = {
                "$gt": ["$_id", {"$literal": self._after_id}]
            }
        documents = await self._read_batch(query)
        if not documents and self._has_after_id:
            self._after_id = None
            self._has_after_id = False
            documents = await self._read_batch({"status": "uploading"})

        if documents:
            self._after_id = documents[-1].get("_id")
            self._has_after_id = True

        classified = []
        for document in documents:
            classified.append(await self._classify(document, observed_at))
        counts = {kind.value: 0 for kind in CandidateClassification}
        for result in classified:
            counts[result.classification.value] += 1
        # No document IDs, checksums, owner/fencing values or correlation IDs.
        logger.info(
            "Maintenance upload scan complete: selected=%d active=%d "
            "potentially_abandoned=%d ambiguous=%d",
            len(classified),
            counts[CandidateClassification.ACTIVE.value],
            counts[CandidateClassification.POTENTIALLY_ABANDONED.value],
            counts[CandidateClassification.AMBIGUOUS.value],
        )
        return classified

    async def _read_batch(self, query: dict) -> list[dict]:
        cursor = self._documents.find(query, self._PROJECTION).sort([("_id", 1)])
        cursor = cursor.limit(self._batch_size)
        return await cursor.to_list(length=self._batch_size)

    async def _classify(
        self, document: dict, now: datetime
    ) -> UploadCandidate:
        def ambiguous(reason: str) -> UploadCandidate:
            return UploadCandidate(
                CandidateClassification.AMBIGUOUS,
                reason,
                _safe_document_ref(document.get("_id")),
            )

        document_id = document.get("_id")
        if not isinstance(document_id, ObjectId):
            return ambiguous("invalid_document_identity")
        if document.get("status") != "uploading":
            return ambiguous("status_changed_during_scan")
        checksum = document.get("checksum")
        size_bytes = document.get("size_bytes")
        if (
            not isinstance(checksum, str)
            or re.fullmatch(r"[0-9a-f]{64}", checksum) is None
            or isinstance(size_bytes, bool)
            or not isinstance(size_bytes, int)
            or size_bytes <= 0
        ):
            return ambiguous("invalid_document_identity")

        owner = document.get("upload_owner_id")
        fencing = document.get("upload_fencing_token")
        lease = document.get("upload_lease_until")
        if (
            not isinstance(owner, str)
            or not owner
            or not isinstance(fencing, str)
            or not fencing
        ):
            return ambiguous("incomplete_upload_ownership")
        if not isinstance(lease, datetime):
            return ambiguous("invalid_upload_lease")
        # BSON Date is UTC; PyMongo may decode it as naive depending on client codec.
        if lease.tzinfo is None:
            lease = lease.replace(tzinfo=timezone.utc)

        file_id = document.get("file_id")
        if file_id is not None:
            if not isinstance(file_id, ObjectId):
                return ambiguous("invalid_gridfs_reference")
            try:
                info = await self._gridfs.stat(file_id)
            except Exception as error:
                logger.warning(
                    "GridFS candidate inspection failed: exception_type=%s",
                    type(error).__name__,
                )
                return ambiguous("gridfs_inspection_failed")
            metadata = getattr(info, "metadata", None) if info is not None else None
            if info is None:
                return ambiguous("referenced_gridfs_file_missing")
            if not isinstance(metadata, dict) or any(
                metadata.get(key) != expected
                for key, expected in (
                    ("document_id", str(document_id)),
                    ("checksum", checksum),
                    ("upload_owner_id", owner),
                    ("upload_fencing_token", fencing),
                )
            ):
                return ambiguous("gridfs_identity_mismatch")
            if getattr(info, "length", None) != size_bytes:
                return ambiguous("gridfs_length_mismatch")
            # Even matching metadata does not prove that a GridFS write ceased.
            return ambiguous("file_reference_on_uploading_document")

        if lease.utcoffset() != timezone.utc.utcoffset(now):
            return ambiguous("non_utc_upload_lease")
        if lease >= now:
            return UploadCandidate(
                CandidateClassification.ACTIVE,
                "valid_owner_and_lease",
                _safe_document_ref(document_id),
            )
        # Expiry says the lease is stale; it does not prove that GridFS writing stopped.
        return UploadCandidate(
            CandidateClassification.POTENTIALLY_ABANDONED,
            "upload_lease_expired",
            _safe_document_ref(document_id),
        )


def _safe_document_ref(document_id: Any) -> str:
    """Return a stable, non-reversible reference for report correlation."""
    return hashlib.sha256(str(document_id).encode("utf-8")).hexdigest()[:16]
