from enum import Enum
from typing import Optional

from datetime import datetime

from bson import ObjectId
from pydantic import BaseModel, Field, ConfigDict


class DocumentStatus(str, Enum):
    """Estado del documento con representación string para MongoDB y APIs."""
    UPLOADING = "uploading"
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class ProcessingCycleHistoryEntry(BaseModel):
    """Compact, append-only audit snapshot of one finished processing cycle."""

    model_config = ConfigDict(extra="forbid")

    processing_cycle_id: Optional[str] = None
    status: Optional[str] = None
    processing_cycle_started_at: Optional[datetime] = None
    attempt_count: Optional[int] = None
    last_attempt_at: Optional[datetime] = None
    last_error: Optional[str] = None
    completed_at: Optional[datetime] = None
    failed_at: Optional[datetime] = None
    correlation_id: Optional[str] = None
    processing_correlation_id: Optional[str] = None


class DocumentModel(BaseModel):
    """Modelo de persistencia para MongoDB con alias de campo y configuración ORM."""

    model_config = ConfigDict(
        from_attributes=True,
        populate_by_name=True,
        arbitrary_types_allowed=True,
    )

    id: Optional[str] = Field(default=None, alias="_id")
    filename: str
    checksum: str
    size_bytes: int
    status: DocumentStatus = DocumentStatus.PENDING
    content: Optional[str] = None
    page_count: Optional[int] = None
    error_message: Optional[str] = None
    created_at: datetime = Field(default_factory=datetime.now)
    updated_at: datetime = Field(default_factory=datetime.now)
    # Original HTTP reception correlation; absent on historical documents.
    correlation_id: Optional[str] = None
    # Durable processing correlation for per-cycle transitions when assigned.
    processing_correlation_id: Optional[str] = None

    # Campos internos para reservas de carga en curso (no se exponen en la API).
    file_id: Optional[ObjectId] = None
    upload_owner_id: Optional[str] = None
    upload_lease_until: Optional[datetime] = None
    upload_fencing_token: Optional[str] = None

    # Campos internos para la propiedad y los reintentos del procesamiento.
    worker_id: Optional[str] = None
    lease_until: Optional[datetime] = None
    heartbeat_at: Optional[datetime] = None
    fencing_token: Optional[str] = None
    processing_cycle_id: Optional[str] = None
    processing_cycle_started_at: Optional[datetime] = None
    # Missing in legacy BSON documents; the empty default is read compatibility.
    processing_cycle_history: list[ProcessingCycleHistoryEntry] = Field(
        default_factory=list
    )
    attempt_count: int = 0
    last_attempt_at: Optional[datetime] = None
    last_error: Optional[str] = None
    next_retry_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    failed_at: Optional[datetime] = None

    # Estado interno de limpieza: None, "pending" o "completed".
    original_cleanup_status: Optional[str] = None
    # Instante en que se confirma la ausencia del PDF original y sus chunks.
    original_deleted_at: Optional[datetime] = None
    # file_id se conserva como referencia histórica tras confirmar la limpieza.
