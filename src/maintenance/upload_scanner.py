"""Bounded, fair, report-only inspection of documents with uploading status."""

import asyncio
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
    DEFERRED_OFFLINE = "deferred_offline"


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
    _GRIDFS_READ_BLOCK_SIZE = 64 * 1024

    def __init__(
        self,
        documents,
        gridfs,
        *,
        batch_size: int,
        max_upload_bytes: int | None = None,
    ):
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size <= 0
        ):
            raise ValueError("batch_size must be a positive integer")
        self._documents = documents
        self._gridfs = gridfs
        self._batch_size = batch_size
        if max_upload_bytes is None:
            from src.config.config import settings

            max_upload_bytes = settings.max_file_size_mb * 1024 * 1024
        if (
            isinstance(max_upload_bytes, bool)
            or not isinstance(max_upload_bytes, int)
            or max_upload_bytes <= 0
        ):
            raise ValueError("max_upload_bytes must be a positive integer")
        self._max_upload_bytes = max_upload_bytes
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
            result = await self._classify(document, observed_at)
            if result.classification is CandidateClassification.POTENTIALLY_ABANDONED:
                result = await self._inspect_abandoned_upload(document)
            classified.append(result)
        counts = {kind.value: 0 for kind in CandidateClassification}
        for result in classified:
            counts[result.classification.value] += 1
        # No document IDs, checksums, owner/fencing values or correlation IDs.
        logger.info(
            "Maintenance upload scan complete: selected=%d active=%d "
            "potentially_abandoned=%d ambiguous=%d deferred_offline=%d",
            len(classified),
            counts[CandidateClassification.ACTIVE.value],
            counts[CandidateClassification.POTENTIALLY_ABANDONED.value],
            counts[CandidateClassification.AMBIGUOUS.value],
            counts[CandidateClassification.DEFERRED_OFFLINE.value],
        )
        return classified

    async def _inspect_abandoned_upload(
        self, document: dict
    ) -> UploadCandidate:
        """Verify a GridFS object, but fail closed because online quiescence is unprovable."""
        document_id = document["_id"]
        expected_size = document.get("size_bytes")
        if expected_size > self._max_upload_bytes:
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "document_size_exceeds_receive_limit_offline_review_required",
                document_id,
            )
        try:
            files = await self._gridfs.find_upload_files(
                str(document_id),
                limit=2,
            )
        except Exception as error:
            logger.warning(
                "GridFS candidate lookup failed: exception_type=%s",
                type(error).__name__,
            )
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "gridfs_candidate_lookup_failed_offline_review_required",
                document_id,
            )

        if not files:
            # No fs.files record does not prove no open writer or buffered data.
            return _candidate(
                CandidateClassification.DEFERRED_OFFLINE,
                "gridfs_file_not_published_writer_quiescence_unproven",
                document_id,
            )
        if len(files) != 1:
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "multiple_gridfs_candidates_offline_review_required",
                document_id,
            )

        gridfs_file = files[0]
        metadata = gridfs_file.get("metadata")
        file_id = gridfs_file.get("_id")
        checksum = document.get("checksum")
        expected_metadata = {
            "document_id": str(document_id),
            "checksum": checksum,
            "upload_owner_id": document.get("upload_owner_id"),
            "upload_fencing_token": document.get("upload_fencing_token"),
        }
        if (
            not isinstance(file_id, ObjectId)
            or not isinstance(metadata, dict)
            or any(metadata.get(key) != value for key, value in expected_metadata.items())
            or isinstance(gridfs_file.get("length"), bool)
            or not isinstance(gridfs_file.get("length"), int)
            or gridfs_file.get("length") > self._max_upload_bytes
            or gridfs_file.get("length") != document.get("size_bytes")
        ):
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "gridfs_metadata_or_length_mismatch_offline_review_required",
                document_id,
            )

        try:
            byte_count, content_hash = await self._hash_gridfs_content(
                file_id,
                expected_size,
                checksum,
            )
        except asyncio.CancelledError:
            raise
        except _GridFSVerificationError as error:
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                f"{error.reason}_offline_review_required",
                document_id,
            )
        except Exception as error:
            logger.warning(
                "GridFS content verification failed: exception_type=%s",
                type(error).__name__,
            )
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "gridfs_content_unavailable_or_incomplete_offline_review_required",
                document_id,
            )
        if byte_count != expected_size:
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "gridfs_content_size_mismatch_offline_review_required",
                document_id,
            )
        if content_hash != checksum:
            return _candidate(
                CandidateClassification.AMBIGUOUS,
                "gridfs_content_checksum_mismatch_offline_review_required",
                document_id,
            )

        # GridFS metadata visibility and a successful read prove current integrity
        # only. They do not prove that an old writer or concurrent deleter has
        # ceased. Ownership fencing protects the document, not in-flight chunks.
        return _candidate(
            CandidateClassification.DEFERRED_OFFLINE,
            "integrity_verified_writer_quiescence_unproven",
            document_id,
        )

    async def _hash_gridfs_content(
        self,
        file_id: ObjectId,
        expected_size: int,
        expected_checksum: str,
    ) -> tuple[int, str]:
        digest = hashlib.sha256()
        byte_count = 0
        stream = self._gridfs.iter_read_chunks(
            file_id,
            block_size=self._GRIDFS_READ_BLOCK_SIZE,
        )
        try:
            async for block in stream:
                if not isinstance(block, bytes) or not block:
                    raise _GridFSVerificationError(
                        "gridfs_content_unavailable_or_incomplete"
                    )
                if len(block) > self._GRIDFS_READ_BLOCK_SIZE:
                    raise _GridFSVerificationError(
                        "gridfs_read_block_exceeded_bound"
                    )
                next_byte_count = byte_count + len(block)
                if next_byte_count > self._max_upload_bytes:
                    raise _GridFSVerificationError(
                        "gridfs_content_exceeds_receive_limit"
                    )
                if next_byte_count > expected_size:
                    raise _GridFSVerificationError(
                        "gridfs_content_size_mismatch"
                    )
                digest.update(block)
                byte_count = next_byte_count
        finally:
            await stream.aclose()

        return byte_count, digest.hexdigest()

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
        if lease.tzinfo is None or lease.utcoffset() is None:
            lease = lease.replace(tzinfo=timezone.utc)
        else:
            lease = lease.astimezone(timezone.utc)
        lease = lease.replace(microsecond=(lease.microsecond // 1000) * 1000)
        if now.tzinfo is None or now.utcoffset() is None:
            now = now.replace(tzinfo=timezone.utc)
        else:
            now = now.astimezone(timezone.utc)
        now = now.replace(
            microsecond=(now.microsecond // 1000) * 1000
        )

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
            if (
                isinstance(getattr(info, "length", None), bool)
                or not isinstance(getattr(info, "length", None), int)
                or getattr(info, "length", None) != size_bytes
            ):
                return ambiguous("gridfs_length_mismatch")
            # Even matching metadata does not prove that a GridFS write ceased.
            return ambiguous("file_reference_on_uploading_document")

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


def _candidate(
    classification: CandidateClassification,
    reason: str,
    document_id: Any,
) -> UploadCandidate:
    return UploadCandidate(
        classification,
        reason,
        _safe_document_ref(document_id),
    )


class _GridFSVerificationError(Exception):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)
