"""BSON-safe preparation of embedded processing-cycle history."""

from collections.abc import Mapping
from copy import deepcopy

from bson import BSON

from src.models.document import ProcessingCycleHistoryEntry


_BSON_MAX_DOCUMENT_BYTES = 16 * 1024 * 1024
# Keep one MiB available for future document fields and BSON encoding overhead.
_BSON_SAFETY_MARGIN_BYTES = 1024 * 1024
MAX_EMBEDDED_DOCUMENT_BYTES = (
    _BSON_MAX_DOCUMENT_BYTES - _BSON_SAFETY_MARGIN_BYTES
)

_CYCLE_AUDIT_FIELDS = (
    "processing_cycle_id",
    "status",
    "processing_cycle_started_at",
    "attempt_count",
    "last_attempt_at",
    "last_error",
    "completed_at",
    "failed_at",
    "correlation_id",
    "processing_correlation_id",
)


class ProcessingCycleHistoryTooLargeError(ValueError):
    """The complete candidate document exceeds the embedded BSON size budget."""


def build_processing_cycle_history_entry(
    document: Mapping,
) -> ProcessingCycleHistoryEntry:
    """Snapshot only audit fields actually present in the persisted document."""
    return ProcessingCycleHistoryEntry(
        **{
            field: document[field]
            for field in _CYCLE_AUDIT_FIELDS
            if field in document and document[field] is not None
        }
    )


def serialize_processing_cycle_history_entry(
    entry: ProcessingCycleHistoryEntry,
) -> dict:
    """Produce BSON-native values; in particular retain datetime and ObjectId types."""
    if not isinstance(entry, ProcessingCycleHistoryEntry):
        raise TypeError("entry must be a ProcessingCycleHistoryEntry")
    return entry.model_dump(exclude_none=True)


def append_processing_cycle_history(
    document: Mapping,
    entry: ProcessingCycleHistoryEntry,
) -> dict:
    """Return a checked copy with one appended entry; never mutate/truncate input."""
    if not isinstance(document, Mapping):
        raise TypeError("document must be a mapping")
    existing = document.get("processing_cycle_history", [])
    if not isinstance(existing, list):
        raise ValueError("processing_cycle_history must be a list")

    candidate = deepcopy(dict(document))
    candidate["processing_cycle_history"] = [
        deepcopy(item) for item in existing
    ] + [serialize_processing_cycle_history_entry(entry)]
    encoded = BSON.encode(candidate)
    if len(encoded) > MAX_EMBEDDED_DOCUMENT_BYTES:
        raise ProcessingCycleHistoryTooLargeError(
            "document plus processing cycle history exceeds the "
            f"{MAX_EMBEDDED_DOCUMENT_BYTES}-byte BSON safety budget"
        )
    return candidate
