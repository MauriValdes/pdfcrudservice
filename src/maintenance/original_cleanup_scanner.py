"""Bounded, report-only inspection of pending cleanup for completed originals."""

import asyncio
import hashlib
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any

from bson import ObjectId

logger = logging.getLogger(__name__)


class CleanupClassification(str, Enum):
    DEFERRED_OFFLINE = "deferred_offline"
    AMBIGUOUS = "ambiguous"
    RETRYABLE = "retryable"


@dataclass(frozen=True)
class OriginalCleanupCandidate:
    """Redacted outcome for one completed-document cleanup candidate."""

    classification: CleanupClassification
    reason: str
    document_ref: str


class OriginalCleanupScanner:
    """Select a fair bounded batch; never deletes or confirms without a safety gate."""

    _PROJECTION = {
        "_id": 1,
        "status": 1,
        "processing_cycle_id": 1,
        "completed_at": 1,
        "file_id": 1,
        "original_cleanup_status": 1,
        "content": 1,
        "page_count": 1,
        "checksum": 1,
        "size_bytes": 1,
    }

    def __init__(
        self,
        documents,
        processing_repository,
        gridfs_repository,
        cleanup_repository,
        *,
        batch_size: int,
    ):
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size <= 0
        ):
            raise ValueError("batch_size must be a positive integer")
        self._documents = documents
        self._processing = processing_repository
        self._gridfs = gridfs_repository
        # Retain the approved delete primitive as a dependency, but do not invoke
        # it: current protocols cannot durably exclude racing writers/references.
        self._cleanup = cleanup_repository
        self._batch_size = batch_size
        self._after_id: Any = None
        self._has_after_id = False

    async def scan_batch(self) -> list[OriginalCleanupCandidate]:
        query: dict[str, Any] = {
            "status": "completed",
            "original_cleanup_status": "pending",
        }
        if self._has_after_id:
            query["$expr"] = {
                "$gt": ["$_id", {"$literal": self._after_id}]
            }
        try:
            documents = await self._read_batch(query)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "Original cleanup batch read failed: exception_type=%s",
                type(error).__name__,
            )
            return [
                self._outcome(
                    CleanupClassification.RETRYABLE,
                    "candidate_batch_read_failed",
                    None,
                )
            ]
        if not documents and self._has_after_id:
            self._after_id = None
            self._has_after_id = False
            try:
                documents = await self._read_batch(
                    {
                        "status": "completed",
                        "original_cleanup_status": "pending",
                    }
                )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning(
                    "Original cleanup batch read failed: exception_type=%s",
                    type(error).__name__,
                )
                return [
                    self._outcome(
                        CleanupClassification.RETRYABLE,
                        "candidate_batch_read_failed",
                        None,
                    )
                ]
        if documents:
            self._after_id = documents[-1].get("_id")
            self._has_after_id = True

        results = []
        for document in documents:
            results.append(await self._inspect(document))

        counts = {classification.value: 0 for classification in CleanupClassification}
        for result in results:
            counts[result.classification.value] += 1
        logger.info(
            "Original cleanup scan complete: selected=%d deferred_offline=%d "
            "ambiguous=%d retryable=%d",
            len(results),
            counts[CleanupClassification.DEFERRED_OFFLINE.value],
            counts[CleanupClassification.AMBIGUOUS.value],
            counts[CleanupClassification.RETRYABLE.value],
        )
        return results

    async def _read_batch(self, query: dict) -> list[dict]:
        cursor = self._documents.find(query, self._PROJECTION)
        cursor = cursor.sort([("_id", 1)]).limit(self._batch_size)
        return await cursor.to_list(length=self._batch_size)

    async def _inspect(self, document: dict) -> OriginalCleanupCandidate:
        document_id = document.get("_id")
        if not isinstance(document_id, ObjectId):
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "invalid_cleanup_identity",
                document_id,
            )
        cycle_id = document.get("processing_cycle_id")
        completed_at = document.get("completed_at")
        file_id = document.get("file_id")
        if (
            document.get("status") != "completed"
            or document.get("original_cleanup_status") != "pending"
            or not isinstance(cycle_id, str)
            or not cycle_id
            or not isinstance(completed_at, datetime)
            or not isinstance(file_id, ObjectId)
        ):
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "invalid_cleanup_identity",
                document_id,
            )
        # BSON dates are decoded naive by the shared Mongo client; interpret
        # those values as UTC to preserve the repository's aware-date contract.
        if completed_at.tzinfo is None:
            from datetime import timezone

            completed_at = completed_at.replace(tzinfo=timezone.utc)
        if (
            not isinstance(document.get("content"), str)
            or isinstance(document.get("page_count"), bool)
            or not isinstance(document.get("page_count"), int)
            or document["page_count"] < 0
        ):
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "processing_result_not_persisted",
                document_id,
            )
        checksum = document.get("checksum")
        size_bytes = document.get("size_bytes")
        if (
            not isinstance(checksum, str)
            or re.fullmatch(r"[0-9a-f]{64}", checksum) is None
            or isinstance(size_bytes, bool)
            or not isinstance(size_bytes, int)
            or size_bytes <= 0
        ):
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "invalid_cleanup_identity",
                document_id,
            )

        try:
            candidate_is_current = (
                await self._processing.validate_original_cleanup_candidate(
                    str(document_id),
                    cycle_id,
                    completed_at,
                    file_id,
                )
            )
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "Original cleanup candidate validation failed: exception_type=%s",
                type(error).__name__,
            )
            return self._outcome(
                CleanupClassification.RETRYABLE,
                "candidate_validation_failed",
                document_id,
            )
        if not candidate_is_current:
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "candidate_identity_or_reference_check_failed",
                document_id,
            )

        try:
            info = await self._gridfs.stat(file_id)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            logger.warning(
                "Original cleanup GridFS inspection failed: exception_type=%s",
                type(error).__name__,
            )
            return self._outcome(
                CleanupClassification.RETRYABLE,
                "gridfs_inspection_failed",
                document_id,
            )
        metadata = getattr(info, "metadata", None) if info is not None else None
        if (
            info is None
            or getattr(info, "file_id", None) != file_id
            or isinstance(getattr(info, "length", None), bool)
            or getattr(info, "length", None) != size_bytes
            or not isinstance(metadata, dict)
            or metadata.get("document_id") != str(document_id)
            or metadata.get("checksum") != checksum
        ):
            return self._outcome(
                CleanupClassification.AMBIGUOUS,
                "gridfs_original_missing_or_identity_mismatch",
                document_id,
            )

        # validate_original_cleanup_candidate performs only a point-in-time
        # reference query. Neither it nor completed status fences a concurrent
        # reference writer or proves every earlier GridFS writer has ceased.
        # Therefore never call delete_and_verify_absent or confirmation here.
        return self._outcome(
            CleanupClassification.DEFERRED_OFFLINE,
            "online_reference_and_writer_exclusion_unproven",
            document_id,
        )

    @staticmethod
    def document_ref(document_id: Any) -> str:
        return hashlib.sha256(str(document_id).encode("utf-8")).hexdigest()[:16]

    @classmethod
    def _outcome(
        cls,
        classification: CleanupClassification,
        reason: str,
        document_id: Any,
    ) -> OriginalCleanupCandidate:
        return OriginalCleanupCandidate(
            classification,
            reason,
            cls.document_ref(document_id),
        )
