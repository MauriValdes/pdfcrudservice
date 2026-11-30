"""Pruebas de integración de reclamos contra MongoDB real de testing."""

import asyncio
import hashlib
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio
from bson import Decimal128, Int64, ObjectId

from src.config.config import MONGO_TEST_DATABASE, settings
from src.database.mongodb import MongoDB
from src.models.document import DocumentModel, DocumentStatus
from src.repository import processing_repository
from src.repository.document_repository import DocumentRepository
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import ProcessingRepository
from src.schemas.document import DocumentCreate


MISSING = object()
FIXED_NOW = datetime(2026, 11, 25, 12, 0, 0, 123000, tzinfo=timezone.utc)


@pytest_asyncio.fixture
async def testing_context():
    """Conecta exclusivamente a pdf_database_test y limpia solo sus fixtures."""
    manager = MongoDB.for_testing()
    resources: list[tuple[ObjectId, str, ObjectId | None]] = []
    validated_test_db = None
    try:
        await manager.connect()
        if (
            manager._testing is not True
            or manager.db is None
            or manager.db.name != MONGO_TEST_DATABASE
        ):
            raise RuntimeError(
                "El fixture solo puede operar sobre pdf_database_test."
            )
        validated_test_db = manager.db
        yield validated_test_db, resources
    finally:
        try:
            if validated_test_db is not None:
                if (
                    manager._testing is not True
                    or manager.db is not validated_test_db
                    or manager.db.name != MONGO_TEST_DATABASE
                ):
                    raise RuntimeError(
                        "Se bloqueó la limpieza fuera de pdf_database_test."
                    )
                collection = validated_test_db[settings.mongo_collection]
                gridfs = GridFSRepository(validated_test_db)
                for document_id, checksum, file_id in reversed(resources):
                    try:
                        if file_id is not None:
                            await gridfs.delete(file_id)
                    finally:
                        await collection.delete_one(
                            {"_id": document_id, "checksum": checksum}
                        )
        finally:
            await manager.disconnect()


def _freeze_claim_clock(monkeypatch, now=FIXED_NOW):
    """Fija el reloj del repositorio sin alterar las fechas del driver Mongo."""
    class FrozenDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return now

    monkeypatch.setattr(processing_repository, "datetime", FrozenDateTime)
    return now


def _build_minimal_pdf(unique_content: str) -> bytes:
    """Construye un PDF mínimo con contenido único para almacenar en GridFS."""
    stream = f"BT /F1 12 Tf 72 720 Td ({unique_content}) Tj ET\n".encode(
        "ascii"
    )
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        (
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>"
        ),
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        (
            f"<< /Length {len(stream)} >>\n".encode("ascii")
            + b"stream\n"
            + stream
            + b"endstream"
        ),
    ]

    pdf = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for number, body in enumerate(objects, start=1):
        offsets.append(len(pdf))
        pdf.extend(f"{number} 0 obj\n".encode("ascii"))
        pdf.extend(body)
        pdf.extend(b"\nendobj\n")

    xref_offset = len(pdf)
    pdf.extend(f"xref\n0 {len(offsets)}\n".encode("ascii"))
    pdf.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        pdf.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    pdf.extend(
        (
            f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\n"
            f"startxref\n{xref_offset}\n%%EOF\n"
        ).encode("ascii")
    )
    return bytes(pdf)


def _normalize_datetime(value: datetime) -> datetime:
    """Normaliza datetimes BSON a UTC y precisión de milisegundos."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.replace(microsecond=(value.microsecond // 1000) * 1000)


async def _create_pending_pdf(db, resources, *, created_at=None, fields=None):
    """Crea uploading, persiste un PDF GridFS y finaliza la reserva a pending."""
    token = uuid.uuid4().hex
    pdf_bytes = _build_minimal_pdf(f"processing-claim-{token}")
    checksum = hashlib.sha256(pdf_bytes).hexdigest()
    filename = f"processing-claim-{token}.pdf"
    repository = DocumentRepository(db)
    gridfs = GridFSRepository(db)
    collection = db[settings.mongo_collection]
    file_id = ObjectId()

    reservation, created = await repository.reserve_document(
        DocumentCreate(
            filename=filename,
            checksum=checksum,
            size_bytes=len(pdf_bytes),
        )
    )
    assert created is True
    document_id = ObjectId(reservation.id)
    resources.append((document_id, checksum, file_id))

    owner_id = str(uuid.uuid4())
    upload_token = str(uuid.uuid4())
    upload_lease_until = datetime.now(timezone.utc) + timedelta(minutes=15)
    _, acquired = await repository.acquire_upload_ownership(
        checksum,
        owner_id,
        upload_token,
        upload_lease_until,
    )
    assert acquired is True

    await gridfs.save(
        file_id,
        filename,
        pdf_bytes,
        metadata={"checksum": checksum},
    )
    finalized = await repository.finalize_upload(
        reservation.id,
        owner_id,
        upload_token,
        file_id,
    )
    assert finalized is True

    updates: dict[str, Any] = dict(fields or {})
    if created_at is not None:
        updates["created_at"] = created_at
    if updates:
        result = await collection.update_one(
            {"_id": document_id, "checksum": checksum},
            {"$set": updates},
        )
        assert result.matched_count == 1

    return {
        "document_id": document_id,
        "checksum": checksum,
        "file_id": file_id,
        "pdf_bytes": pdf_bytes,
        "upload_owner_id": owner_id,
        "upload_fencing_token": upload_token,
        "upload_lease_until": upload_lease_until,
    }


async def _claim_processing_document(
    db,
    resources,
    monkeypatch,
    *,
    worker_id="heartbeat-worker",
    attempt_count=4,
    now=FIXED_NOW,
):
    """Crea un fixture registrado y lo reclama para preparar el heartbeat."""
    now = _freeze_claim_clock(monkeypatch, now)
    cycle_id = str(uuid.uuid4())
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "attempt_count": attempt_count,
            "processing_cycle_id": cycle_id,
            "processing_cycle_started_at": now,
        },
    )
    claimed = await ProcessingRepository(db).claim_pending(worker_id)
    assert claimed is not None
    assert claimed.id == str(document["document_id"])
    return document, claimed, now, cycle_id


async def _insert_raw_pending(db, resources, *, file_id=MISSING, fields=None):
    """Inserta un documento de testing para filtros con valores no válidos."""
    token = uuid.uuid4().hex
    checksum = hashlib.sha256(token.encode("ascii")).hexdigest()
    document_id = ObjectId()
    document = {
        "_id": document_id,
        "filename": f"raw-claim-{token}.pdf",
        "checksum": checksum,
        "size_bytes": 1,
        "status": DocumentStatus.PENDING.value,
        "created_at": FIXED_NOW,
        "updated_at": FIXED_NOW,
        "attempt_count": 0,
    }
    if file_id is not MISSING:
        document["file_id"] = file_id
    document.update(fields or {})
    await db[settings.mongo_collection].insert_one(document)
    resources.append((document_id, checksum, None))
    return document_id


async def _unset_raw_fields(db, document_id, *field_names):
    if not field_names:
        return
    result = await db[settings.mongo_collection].update_one(
        {"_id": document_id},
        {"$unset": {field: "" for field in field_names}},
    )
    assert result.matched_count == 1


async def _insert_processing_attempt_document(
    db,
    resources,
    *,
    attempt_count=0,
    fields=None,
    unset_fields=(),
):
    """Inserta un documento processing propio para probar la autorización."""
    worker_id = "attempt-worker"
    fencing_token = "attempt-fencing-token"
    processing_cycle_id = "attempt-cycle-id"
    document_fields = {
        "status": DocumentStatus.PROCESSING.value,
        "worker_id": worker_id,
        "fencing_token": fencing_token,
        "processing_cycle_id": processing_cycle_id,
        "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=1),
        "lease_until": FIXED_NOW,
        "updated_at": FIXED_NOW - timedelta(seconds=2),
    }
    if attempt_count is not MISSING:
        document_fields["attempt_count"] = attempt_count
    document_fields.update(fields or {})
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields=document_fields,
    )
    fields_to_unset = list(unset_fields)
    if attempt_count is MISSING:
        fields_to_unset.append("attempt_count")
    await _unset_raw_fields(db, document_id, *fields_to_unset)
    return {
        "document_id": document_id,
        "worker_id": worker_id,
        "fencing_token": fencing_token,
        "processing_cycle_id": processing_cycle_id,
    }


async def _insert_processing_completion_document(
    db,
    resources,
    *,
    attempt_count=1,
    fields=None,
    unset_fields=(),
):
    """Inserta un fixture propio con el último intento ya autorizado."""
    completion_fields = {
        "last_attempt_at": FIXED_NOW,
        "completed_at": None,
        "failed_at": None,
    }
    completion_fields.update(fields or {})
    return await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
        fields=completion_fields,
        unset_fields=unset_fields,
    )


async def _claim_and_record_processing_attempt(
    db,
    resources,
    monkeypatch,
    *,
    attempt_count=0,
    now=FIXED_NOW,
    worker_id="completion-worker",
):
    """Prepara un PDF real, lo reclama y persiste el intento antes de completar."""
    document, claimed, captured_now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        worker_id=worker_id,
        attempt_count=attempt_count,
        now=now,
    )
    authorized_attempt = await ProcessingRepository(db).record_ms2_attempt(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        claimed.processing_cycle_id,
    )
    assert authorized_attempt == attempt_count + 1
    return document, claimed, captured_now, cycle_id, authorized_attempt


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_persists_successful_claim_and_returns_document_model(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "attempt_count": 6,
            "processing_cycle_id": str(uuid.uuid4()),
            "processing_cycle_started_at": now - timedelta(minutes=1),
        },
    )
    repository = ProcessingRepository(db)
    worker_id = "integration-worker-success"
    collection = db[settings.mongo_collection]

    claimed = await repository.claim_pending(worker_id)

    assert isinstance(claimed, DocumentModel)
    assert claimed.id == str(document["document_id"])
    assert claimed.status == DocumentStatus.PROCESSING
    assert claimed.worker_id == worker_id
    assert _normalize_datetime(claimed.lease_until) == now + timedelta(seconds=60)
    assert _normalize_datetime(claimed.heartbeat_at) == now
    assert _normalize_datetime(claimed.updated_at) == now
    uuid.UUID(claimed.fencing_token)
    uuid.UUID(claimed.processing_cycle_id)
    assert _normalize_datetime(claimed.processing_cycle_started_at) == (
        now - timedelta(minutes=1)
    )
    assert claimed.fencing_token != claimed.processing_cycle_id
    assert claimed.attempt_count == 6
    assert claimed.file_id == document["file_id"]

    persisted = await collection.find_one({"_id": document["document_id"]})
    assert persisted is not None
    assert persisted["status"] == DocumentStatus.PROCESSING.value
    assert persisted["worker_id"] == worker_id
    assert _normalize_datetime(persisted["lease_until"]) == now + timedelta(
        seconds=60
    )
    assert _normalize_datetime(persisted["heartbeat_at"]) == now
    assert _normalize_datetime(persisted["updated_at"]) == now
    assert persisted["fencing_token"] == claimed.fencing_token
    assert persisted["processing_cycle_id"] == claimed.processing_cycle_id
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == (
        now - timedelta(minutes=1)
    )
    assert persisted["attempt_count"] == 6
    assert persisted["file_id"] == document["file_id"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_returns_none_when_there_are_no_eligible_candidates(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    await _insert_raw_pending(
        db,
        resources,
        file_id=None,
    )

    result = await ProcessingRepository(db).claim_pending("worker-no-candidate")

    assert result is None


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "expired_lease"),
    [
        (DocumentStatus.UPLOADING.value, False),
        (DocumentStatus.PROCESSING.value, True),
        (DocumentStatus.COMPLETED.value, False),
        (DocumentStatus.FAILED.value, False),
    ],
    ids=["uploading", "processing-expired-lease", "completed", "failed"],
)
async def test_claim_excludes_documents_outside_pending_state(
    testing_context, monkeypatch, status, expired_lease
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    fields = {"status": status}
    if expired_lease:
        fields["lease_until"] = now - timedelta(seconds=1)
    document = await _create_pending_pdf(db, resources, fields=fields)
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})

    result = await ProcessingRepository(db).claim_pending("worker-status")

    after = await collection.find_one({"_id": document["document_id"]})
    assert result is None
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "file_id"),
    [
        ("missing", MISSING),
        ("null", None),
        ("string", "not-an-object-id"),
        ("integer", 42),
        ("empty-array", []),
    ],
    ids=["missing", "null", "string", "integer", "empty-array"],
)
async def test_claim_excludes_invalid_file_id_values_without_mutation(
    testing_context, monkeypatch, case, file_id
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=file_id,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    result = await ProcessingRepository(db).claim_pending("worker-invalid-file")

    after = await collection.find_one({"_id": document_id})
    assert result is None, f"file_id case {case!r} was unexpectedly claimed"
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_excludes_array_containing_objectids_without_mutation(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=[ObjectId(), ObjectId()],
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    result = await ProcessingRepository(db).claim_pending("worker-array-file")

    after = await collection.find_one({"_id": document_id})
    assert after == before, (
        "MongoDB reclamó o modificó un documento cuyo file_id es un array "
        "con elementos ObjectId"
    )
    assert result is None


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "next_retry_at", "eligible"),
    [
        ("missing", MISSING, True),
        ("null", None, True),
        ("past", FIXED_NOW - timedelta(seconds=1), True),
        ("equal", FIXED_NOW, True),
        ("future", FIXED_NOW + timedelta(seconds=1), False),
    ],
    ids=["missing", "null", "past", "equal", "future"],
)
async def test_claim_respects_next_retry_at_eligibility(
    testing_context,
    monkeypatch,
    case,
    next_retry_at,
    eligible,
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    cycle_id = str(uuid.uuid4())
    cycle_started_at = now - timedelta(minutes=1)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "processing_cycle_id": cycle_id,
            "processing_cycle_started_at": cycle_started_at,
        },
    )
    collection = db[settings.mongo_collection]
    document_filter = {"_id": document["document_id"]}
    if next_retry_at is MISSING:
        await collection.update_one(
            document_filter,
            {"$unset": {"next_retry_at": ""}},
        )
    else:
        await collection.update_one(
            document_filter,
            {"$set": {"next_retry_at": next_retry_at}},
        )
    before = await collection.find_one(document_filter)
    assert before["processing_cycle_id"] == cycle_id
    assert _normalize_datetime(before["processing_cycle_started_at"]) == (
        cycle_started_at
    )

    result = await ProcessingRepository(db).claim_pending("worker-retry-time")

    after = await collection.find_one(document_filter)
    if eligible:
        assert isinstance(result, DocumentModel), f"{case} should be eligible"
        assert result.id == str(document["document_id"])
        assert _normalize_datetime(result.heartbeat_at) == now
        assert after["status"] == DocumentStatus.PROCESSING.value
    else:
        assert result is None
        assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_selects_oldest_created_at_then_smallest_id(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    tied_time = FIXED_NOW - timedelta(minutes=2)
    oldest = await _create_pending_pdf(
        db,
        resources,
        created_at=FIXED_NOW - timedelta(minutes=3),
    )
    tied_a = await _create_pending_pdf(db, resources, created_at=tied_time)
    tied_b = await _create_pending_pdf(db, resources, created_at=tied_time)
    tied_first = min(
        (tied_a, tied_b),
        key=lambda item: item["document_id"],
    )
    repository = ProcessingRepository(db)

    first = await repository.claim_pending("worker-order-1")
    second = await repository.claim_pending("worker-order-2")

    assert first is not None
    assert first.id == str(oldest["document_id"])
    assert second is not None
    assert second.id == str(tied_first["document_id"])


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cycle_case",
    ["both-missing", "id-missing", "started-at-missing", "both-null", "existing"],
)
async def test_claim_initializes_or_preserves_cycle_on_real_mongodb(
    testing_context, monkeypatch, cycle_case
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    existing_cycle = str(uuid.uuid4())
    existing_started_at = FIXED_NOW - timedelta(minutes=2)
    fields = {}
    if cycle_case == "both-null":
        fields.update(
            {
                "processing_cycle_id": None,
                "processing_cycle_started_at": None,
            }
        )
    elif cycle_case in {"id-missing", "started-at-missing"}:
        fields.update(
            {
                "processing_cycle_id": None,
                "processing_cycle_started_at": None,
            }
        )
    elif cycle_case == "existing":
        fields.update(
            {
                "processing_cycle_id": existing_cycle,
                "processing_cycle_started_at": existing_started_at,
            }
        )
    document = await _create_pending_pdf(db, resources, fields=fields)
    unset_fields = {}
    if cycle_case in {"both-missing", "id-missing"}:
        unset_fields["processing_cycle_id"] = ""
    if cycle_case in {"both-missing", "started-at-missing"}:
        unset_fields["processing_cycle_started_at"] = ""
    if unset_fields:
        await db[settings.mongo_collection].update_one(
            {"_id": document["document_id"]},
            {"$unset": unset_fields},
        )

    claimed = await ProcessingRepository(db).claim_pending("worker-cycle")

    assert claimed is not None
    uuid.UUID(claimed.fencing_token)
    if cycle_case == "existing":
        assert claimed.processing_cycle_id == existing_cycle
        expected_started_at = existing_started_at
    else:
        uuid.UUID(claimed.processing_cycle_id)
        expected_started_at = FIXED_NOW
        assert claimed.processing_cycle_started_at is not None
        assert _normalize_datetime(claimed.processing_cycle_started_at) == FIXED_NOW
    assert claimed.fencing_token != claimed.processing_cycle_id
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert persisted is not None
    assert persisted["processing_cycle_id"] == claimed.processing_cycle_id
    assert _normalize_datetime(
        persisted["processing_cycle_started_at"]
    ) == expected_started_at
    assert persisted["attempt_count"] == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_initializes_new_cycle_when_attempt_count_is_absent(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
        },
    )
    await _unset_raw_fields(db, document_id, "attempt_count")

    claimed = await ProcessingRepository(db).claim_pending("worker-missing-count")

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document_id}
    )
    assert claimed is not None
    uuid.UUID(claimed.processing_cycle_id)
    assert _normalize_datetime(claimed.processing_cycle_started_at) == now
    assert persisted["processing_cycle_id"] == claimed.processing_cycle_id
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == now
    assert "attempt_count" not in persisted


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_initial_cycle_ignores_upload_metadata(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            "upload_owner_id": "upload-owner-still-present",
            "upload_lease_until": now + timedelta(minutes=10),
            "upload_fencing_token": "upload-token-still-present",
        },
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-upload-independent")

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document_id}
    )
    assert claimed is not None
    assert _normalize_datetime(claimed.processing_cycle_started_at) == now
    assert persisted["upload_owner_id"] == "upload-owner-still-present"
    assert _normalize_datetime(persisted["upload_lease_until"]) == (
        now + timedelta(minutes=10)
    )
    assert persisted["upload_fencing_token"] == "upload-token-still-present"


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("last_attempt_at", FIXED_NOW - timedelta(seconds=1)),
        ("last_error", "previous classified failure"),
        ("completed_at", FIXED_NOW - timedelta(seconds=1)),
        ("failed_at", FIXED_NOW - timedelta(seconds=1)),
        ("next_retry_at", FIXED_NOW - timedelta(seconds=1)),
        ("worker_id", "previous-worker"),
        ("lease_until", FIXED_NOW - timedelta(seconds=1)),
        ("heartbeat_at", FIXED_NOW - timedelta(seconds=1)),
        ("fencing_token", "previous-fencing-token"),
    ],
)
async def test_claim_rejects_empty_cycle_with_processing_evidence_without_mutation(
    testing_context, monkeypatch, field, value
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            field: value,
        },
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    result = await ProcessingRepository(db).claim_pending("worker-evidence-check")

    after = await collection.find_one({"_id": document_id})
    assert result is None, f"{field} is evidence of prior processing"
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("content", "manually supplied before processing"),
        ("page_count", 0),
        ("error_message", "manual annotation before processing"),
    ],
)
async def test_claim_allows_and_preserves_public_fields_without_prior_processing(
    testing_context, monkeypatch, field, value
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            field: value,
        },
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-public-fields")

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document_id}
    )
    assert claimed is not None
    assert getattr(claimed, field) == value
    assert persisted[field] == value
    assert uuid.UUID(claimed.processing_cycle_id)
    assert _normalize_datetime(claimed.processing_cycle_started_at) == now
    assert persisted["processing_cycle_id"] == claimed.processing_cycle_id
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == now
    assert claimed.attempt_count == 0
    assert persisted["attempt_count"] == 0


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("last_error", ""),
        ("worker_id", False),
        ("last_attempt_at", 0),
        ("lease_until", []),
        ("heartbeat_at", [None]),
    ],
    ids=[
        "empty-string",
        "false",
        "zero",
        "empty-array",
        "array-containing-null",
    ],
)
async def test_claim_rejects_falsy_non_null_internal_metadata_without_mutation(
    testing_context, monkeypatch, field, value
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            field: value,
        },
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    try:
        result = await ProcessingRepository(db).claim_pending("worker-falsy-metadata")
    except Exception as error:
        result = error

    after = await collection.find_one({"_id": document_id})
    assert (result is None, after == before) == (True, True), (
        f"{field}={value!r} is present, non-null internal metadata"
    )


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "attempt_count"),
    [
        ("explicit-null", None),
        ("negative", -1),
        ("boolean", True),
        ("boolean-false", False),
        ("array", [0]),
        ("string", "0"),
        ("double", 0.0),
        ("decimal128", Decimal128("0")),
    ],
    ids=[
        "explicit-null",
        "negative",
        "boolean",
        "boolean-false",
        "array-containing-zero",
        "string",
        "double",
        "decimal128",
    ],
)
async def test_claim_rejects_invalid_initial_attempt_count_without_mutation(
    testing_context, monkeypatch, case, attempt_count
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            "attempt_count": attempt_count,
        },
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    try:
        result = await ProcessingRepository(db).claim_pending("worker-count-check")
    except Exception as error:
        result = error

    after = await collection.find_one({"_id": document_id})
    assert result is None, f"attempt_count case {case!r} must not be claimed"
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "attempt_count", "expected_type"),
    [
        ("bson-int32-zero", 0, int),
        ("bson-int64-zero", Int64(0), Int64),
    ],
)
async def test_claim_accepts_bson_int32_and_int64_zero_attempt_counts(
    testing_context, monkeypatch, case, attempt_count, expected_type
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db,
        resources,
        file_id=ObjectId(),
        fields={
            "processing_cycle_id": None,
            "processing_cycle_started_at": None,
            "attempt_count": attempt_count,
        },
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})
    assert type(before["attempt_count"]) is expected_type

    claimed = await ProcessingRepository(db).claim_pending(f"worker-{case}")

    after = await collection.find_one({"_id": document_id})
    assert claimed is not None
    assert type(after["attempt_count"]) is expected_type
    assert after["attempt_count"] == 0
    assert claimed.attempt_count == 0
    assert _normalize_datetime(claimed.processing_cycle_started_at) == now


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "fields", "unset_fields"),
    [
        (
            "id-without-start",
            {"processing_cycle_id": "existing-cycle"},
            ("processing_cycle_started_at",),
        ),
        (
            "id-with-null-start",
            {"processing_cycle_id": "existing-cycle", "processing_cycle_started_at": None},
            (),
        ),
        (
            "start-without-id",
            {"processing_cycle_started_at": FIXED_NOW},
            ("processing_cycle_id",),
        ),
        (
            "start-with-null-id",
            {"processing_cycle_id": None, "processing_cycle_started_at": FIXED_NOW},
            (),
        ),
        (
            "empty-id",
            {"processing_cycle_id": "", "processing_cycle_started_at": FIXED_NOW},
            (),
        ),
        (
            "array-id-containing-string",
            {"processing_cycle_id": ["existing-cycle"], "processing_cycle_started_at": FIXED_NOW},
            (),
        ),
        (
            "integer-id",
            {"processing_cycle_id": 7, "processing_cycle_started_at": FIXED_NOW},
            (),
        ),
        (
            "string-date",
            {"processing_cycle_id": "existing-cycle", "processing_cycle_started_at": "2026-11-25"},
            (),
        ),
        (
            "array-date-containing-date",
            {"processing_cycle_id": "existing-cycle", "processing_cycle_started_at": [FIXED_NOW]},
            (),
        ),
        (
            "future-date",
            {
                "processing_cycle_id": "existing-cycle",
                "processing_cycle_started_at": FIXED_NOW + timedelta(seconds=1),
            },
            (),
        ),
        (
            "both-absent-positive-count",
            {"attempt_count": 1},
            ("processing_cycle_id", "processing_cycle_started_at"),
        ),
    ],
)
async def test_claim_rejects_inconsistent_cycle_without_mutation(
    testing_context, monkeypatch, case, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document_id = await _insert_raw_pending(
        db, resources, file_id=ObjectId(), fields=fields
    )
    await _unset_raw_fields(db, document_id, *unset_fields)
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document_id})

    try:
        result = await ProcessingRepository(db).claim_pending("worker-cycle-check")
    except Exception as error:
        result = error

    after = await collection.find_one({"_id": document_id})
    assert result is None, f"inconsistent cycle {case!r} must not be claimed"
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_preserves_expired_existing_cycle_and_fully_consumed_attempts(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    cycle_id = str(uuid.uuid4())
    cycle_started_at = now - timedelta(minutes=11)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "processing_cycle_id": cycle_id,
            "processing_cycle_started_at": cycle_started_at,
            "attempt_count": 5,
            "last_attempt_at": now - timedelta(seconds=2),
            "next_retry_at": now - timedelta(seconds=1),
        },
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-expired-cycle")

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert claimed is not None
    assert claimed.processing_cycle_id == cycle_id
    assert _normalize_datetime(claimed.processing_cycle_started_at) == cycle_started_at
    assert claimed.attempt_count == 5
    assert persisted["processing_cycle_id"] == cycle_id
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == cycle_started_at
    assert persisted["attempt_count"] == 5


@pytest.mark.integration
@pytest.mark.asyncio
async def test_automatic_retry_claim_preserves_original_cycle_and_window(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    cycle_id = str(uuid.uuid4())
    cycle_started_at = now - timedelta(minutes=4)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "processing_cycle_id": cycle_id,
            "processing_cycle_started_at": cycle_started_at,
            "attempt_count": 2,
            "last_attempt_at": now - timedelta(seconds=5),
            "last_error": "temporary upstream failure",
            "next_retry_at": now - timedelta(seconds=1),
        },
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-auto-retry")

    assert claimed is not None
    assert claimed.processing_cycle_id == cycle_id
    assert _normalize_datetime(claimed.processing_cycle_started_at) == cycle_started_at
    assert claimed.attempt_count == 2
    assert _normalize_datetime(claimed.last_attempt_at) == now - timedelta(seconds=5)
    assert claimed.last_error == "temporary upstream failure"
    assert _normalize_datetime(claimed.next_retry_at) == now - timedelta(seconds=1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_claim_preserves_retry_count_and_cycle_but_renews_fencing_token(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    existing_cycle = str(uuid.uuid4())
    previous_token = str(uuid.uuid4())
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "attempt_count": 7,
            "processing_cycle_id": existing_cycle,
            "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=3),
            "fencing_token": previous_token,
        },
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-retry")

    assert claimed is not None
    assert claimed.attempt_count == 7
    assert claimed.processing_cycle_id == existing_cycle
    assert _normalize_datetime(claimed.processing_cycle_started_at) == (
        FIXED_NOW - timedelta(minutes=3)
    )
    assert claimed.fencing_token != previous_token
    uuid.UUID(claimed.fencing_token)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_first_claim_initializes_one_cycle_pair(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={"attempt_count": 0},
    )
    collection = db[settings.mongo_collection]
    await _unset_raw_fields(
        db,
        document["document_id"],
        "processing_cycle_id",
        "processing_cycle_started_at",
    )
    before = await collection.find_one({"_id": document["document_id"]})
    assert "processing_cycle_id" not in before
    assert "processing_cycle_started_at" not in before
    assert before["attempt_count"] == 0

    first_repository = ProcessingRepository(db)
    second_repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def claim_after_barrier(repository, worker_id):
        await barrier.wait()
        return await repository.claim_pending(worker_id)

    first, second = await asyncio.gather(
        claim_after_barrier(first_repository, "worker-first-cycle-a"),
        claim_after_barrier(second_repository, "worker-first-cycle-b"),
    )

    winners = [result for result in (first, second) if result is not None]
    losers = [result for result in (first, second) if result is None]
    assert len(winners) == 1
    assert len(losers) == 1
    winner = winners[0]

    persisted = await collection.find_one({"_id": document["document_id"]})
    assert persisted is not None
    assert uuid.UUID(persisted["processing_cycle_id"])
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == now
    assert persisted["processing_cycle_id"] == winner.processing_cycle_id
    assert _normalize_datetime(winner.processing_cycle_started_at) == now
    assert persisted["fencing_token"] == winner.fencing_token
    assert winner.attempt_count == persisted["attempt_count"] == 0
    assert await collection.count_documents(
        {
            "_id": document["document_id"],
            "processing_cycle_id": winner.processing_cycle_id,
            "processing_cycle_started_at": now,
        }
    ) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_concurrent_workers_cannot_claim_the_same_document(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document = await _create_pending_pdf(
        db,
        resources,
        fields={
            "attempt_count": 5,
            "processing_cycle_id": str(uuid.uuid4()),
            "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=1),
        },
    )
    first_repository = ProcessingRepository(db)
    second_repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def claim_after_barrier(repository, worker_id):
        await barrier.wait()
        return await repository.claim_pending(worker_id)

    first, second = await asyncio.gather(
        claim_after_barrier(first_repository, "worker-concurrent-a"),
        claim_after_barrier(second_repository, "worker-concurrent-b"),
    )

    winners = [result for result in (first, second) if result is not None]
    losers = [result for result in (first, second) if result is None]
    assert len(winners) == 1
    assert len(losers) == 1
    winner = winners[0]

    collection = db[settings.mongo_collection]
    persisted = await collection.find_one({"_id": document["document_id"]})
    assert persisted is not None
    assert persisted["status"] == DocumentStatus.PROCESSING.value
    assert persisted["worker_id"] == winner.worker_id
    assert persisted["worker_id"] in {
        "worker-concurrent-a",
        "worker-concurrent-b",
    }
    assert persisted["fencing_token"] == winner.fencing_token
    assert persisted["attempt_count"] == 5
    assert persisted["processing_cycle_id"] == winner.processing_cycle_id
    assert _normalize_datetime(
        persisted["processing_cycle_started_at"]
    ) == FIXED_NOW - timedelta(minutes=1)
    assert await collection.count_documents(
        {"_id": document["document_id"]}
    ) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_active_upload_lease_does_not_block_processing_claim(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document = await _create_pending_pdf(db, resources)
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})
    assert _normalize_datetime(before["upload_lease_until"]) > datetime.now(
        timezone.utc
    )

    claimed = await ProcessingRepository(db).claim_pending("worker-active-upload")

    assert claimed is not None
    assert claimed.id == str(document["document_id"])
    persisted = await collection.find_one({"_id": document["document_id"]})
    assert persisted["upload_owner_id"] == before["upload_owner_id"]
    assert persisted["upload_fencing_token"] == before["upload_fencing_token"]
    assert persisted["upload_lease_until"] == before["upload_lease_until"]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_dollar_prefixed_worker_id_is_persisted_literally(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    document = await _create_pending_pdf(db, resources)
    worker_id = "$integrationWorker"

    claimed = await ProcessingRepository(db).claim_pending(worker_id)

    assert claimed is not None
    assert claimed.worker_id == worker_id
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert persisted["worker_id"] == worker_id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_processing_collection_inherits_durable_write_concern(testing_context):
    db, _ = testing_context
    collection = ProcessingRepository(db).collection

    assert collection.write_concern.document == {"w": 1, "j": True}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_persists_all_three_timestamps(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    await collection.update_one(
        {"_id": document["document_id"], "checksum": document["checksum"]},
        {
            "$set": {
                "lease_until": now + timedelta(seconds=10),
                "heartbeat_at": now - timedelta(seconds=5),
                "updated_at": now - timedelta(seconds=5),
            }
        },
    )

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )

    persisted = await collection.find_one({"_id": document["document_id"]})
    assert renewed is True
    assert _normalize_datetime(persisted["heartbeat_at"]) == now
    assert _normalize_datetime(persisted["lease_until"]) == now + timedelta(
        seconds=60
    )
    assert _normalize_datetime(persisted["updated_at"]) == now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_preserves_cycle_attempts_and_upload_fields(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        attempt_count=9,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert renewed is True
    assert after["processing_cycle_id"] == cycle_id == before["processing_cycle_id"]
    assert after["processing_cycle_started_at"] == before[
        "processing_cycle_started_at"
    ]
    assert _normalize_datetime(after["processing_cycle_started_at"]) == now
    assert after["attempt_count"] == 9 == before["attempt_count"]
    for field in (
        "upload_owner_id",
        "upload_lease_until",
        "upload_fencing_token",
    ):
        assert after[field] == before[field]
    assert _normalize_datetime(after["lease_until"]) >= now + timedelta(seconds=60)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_rejects_expired_lease(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": now - timedelta(milliseconds=1)}},
    )
    before = await collection.find_one({"_id": document["document_id"]})

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert renewed is False
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_accepts_exact_expiration_boundary(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": now}},
    )

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )

    persisted = await collection.find_one({"_id": document["document_id"]})
    assert renewed is True
    assert _normalize_datetime(persisted["lease_until"]) == now + timedelta(
        seconds=60
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_rejects_different_worker_id(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        "another-worker",
        claimed.fencing_token,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert renewed is False
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_rejects_different_fencing_token(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})

    renewed = await ProcessingRepository(db).renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        str(uuid.uuid4()),
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert renewed is False
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_renew_processing_lease_returns_false_for_missing_document(
    testing_context, monkeypatch
):
    db, _ = testing_context
    now = _freeze_claim_clock(monkeypatch)

    renewed = await ProcessingRepository(db).renew_processing_lease(
        str(ObjectId()),
        "heartbeat-worker",
        str(uuid.uuid4()),
    )

    assert renewed is False
    assert now == FIXED_NOW


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_heartbeats_do_not_move_lease_or_timestamps_backwards(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    later_now = now + timedelta(seconds=5)
    clock_values = [now, later_now]

    class ConcurrentHeartbeatClock:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return clock_values.pop(0)

    monkeypatch.setattr(processing_repository, "datetime", ConcurrentHeartbeatClock)
    repository = ProcessingRepository(db)

    first, second = await asyncio.gather(
        repository.renew_processing_lease(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
        ),
        repository.renew_processing_lease(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
        ),
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert first is True
    assert second is True
    assert clock_values == []
    assert _normalize_datetime(persisted["heartbeat_at"]) == later_now
    assert _normalize_datetime(persisted["updated_at"]) == later_now
    assert _normalize_datetime(persisted["lease_until"]) == later_now + timedelta(
        seconds=60
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_old_processing_owner_cannot_renew_after_new_owner_acquires_document(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, _ = await _claim_processing_document(
        db, resources, monkeypatch
    )
    collection = db[settings.mongo_collection]
    new_worker_id = "new-heartbeat-owner"
    new_fencing_token = str(uuid.uuid4())
    new_lease_until = now + timedelta(seconds=90)
    await collection.update_one(
        {"_id": document["document_id"]},
        {
            "$set": {
                "worker_id": new_worker_id,
                "fencing_token": new_fencing_token,
                "lease_until": new_lease_until,
            }
        },
    )
    before = await collection.find_one({"_id": document["document_id"]})

    renewed = await ProcessingRepository(db).renew_processing_lease(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert renewed is False
    assert after == before
    assert after["worker_id"] == new_worker_id
    assert after["fencing_token"] == new_fencing_token
    assert _normalize_datetime(after["lease_until"]) == new_lease_until


async def _prepare_expired_processing_document(
    db,
    resources,
    monkeypatch,
    *,
    worker_id="expired-owner",
    status=DocumentStatus.PROCESSING.value,
    old_worker_id=MISSING,
):
    document, claimed, now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        worker_id=worker_id,
        attempt_count=8,
    )
    fields = {
        "lease_until": now - timedelta(seconds=1),
        "heartbeat_at": now - timedelta(seconds=2),
        "updated_at": now - timedelta(seconds=3),
        "next_retry_at": now + timedelta(minutes=3),
        "status": status,
        "upload_owner_id": "upload-owner-preserved",
        "upload_lease_until": now + timedelta(minutes=10),
        "upload_fencing_token": "upload-token-preserved",
    }
    if old_worker_id is None:
        fields["worker_id"] = None
    elif old_worker_id is not MISSING:
        fields["worker_id"] = old_worker_id
    update = {"$set": fields}
    if old_worker_id is MISSING:
        update["$unset"] = {"worker_id": ""}
    result = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"], "checksum": document["checksum"]},
        update,
    )
    assert result.matched_count == 1
    before = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    return document, claimed, now, cycle_id, before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_persists_new_owner_and_preserves_metadata(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, cycle_id, before = (
        await _prepare_expired_processing_document(
            db, resources, monkeypatch, old_worker_id="expired-owner"
        )
    )
    new_worker_id = "recovery-owner"

    recovered = await ProcessingRepository(db).recover_expired_processing(
        new_worker_id
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"], "checksum": document["checksum"]}
    )
    assert recovered is not None
    assert recovered.id == str(document["document_id"])
    assert recovered.worker_id == new_worker_id
    assert after["worker_id"] == new_worker_id
    assert recovered.fencing_token != old_claim.fencing_token
    assert after["fencing_token"] != before["fencing_token"]
    assert recovered.fencing_token == after["fencing_token"]
    assert len(uuid.UUID(after["fencing_token"]).hex) == 32
    assert _normalize_datetime(after["lease_until"]) == now + timedelta(seconds=60)
    assert _normalize_datetime(recovered.lease_until) == _normalize_datetime(
        after["lease_until"]
    )
    assert _normalize_datetime(after["heartbeat_at"]) == now
    assert _normalize_datetime(recovered.heartbeat_at) == _normalize_datetime(
        after["heartbeat_at"]
    )
    assert after["status"] == DocumentStatus.PROCESSING.value
    assert after["processing_cycle_id"] == before["processing_cycle_id"] == cycle_id
    assert recovered.processing_cycle_id == after["processing_cycle_id"]
    assert after["processing_cycle_started_at"] == before[
        "processing_cycle_started_at"
    ]
    assert _normalize_datetime(after["processing_cycle_started_at"]) == now
    assert _normalize_datetime(recovered.processing_cycle_started_at) == now
    assert after["attempt_count"] == before["attempt_count"] == 8
    assert recovered.attempt_count == after["attempt_count"]
    assert after["next_retry_at"] == before["next_retry_at"]
    assert _normalize_datetime(after["updated_at"]) == _normalize_datetime(
        before["updated_at"]
    )
    for field in (
        "upload_owner_id",
        "upload_lease_until",
        "upload_fencing_token",
    ):
        assert after[field] == before[field]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_accepts_coherent_exhausted_cycle(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, _, now, cycle_id, before = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner"
    )
    started_at = now - timedelta(minutes=11)
    update = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {
            "$set": {
                "attempt_count": 5,
                "processing_cycle_started_at": started_at,
                "last_attempt_at": now - timedelta(seconds=5),
                "next_retry_at": now - timedelta(seconds=1),
            }
        },
    )
    assert update.matched_count == 1

    recovered = await ProcessingRepository(db).recover_expired_processing(
        "recovery-after-budget"
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert recovered is not None
    assert recovered.processing_cycle_id == cycle_id
    assert _normalize_datetime(recovered.processing_cycle_started_at) == started_at
    assert recovered.attempt_count == 5
    assert after["processing_cycle_id"] == before["processing_cycle_id"] == cycle_id
    assert _normalize_datetime(after["processing_cycle_started_at"]) == started_at
    assert after["attempt_count"] == 5
    assert _normalize_datetime(after["last_attempt_at"]) == now - timedelta(seconds=5)
    assert _normalize_datetime(after["next_retry_at"]) == now - timedelta(seconds=1)


def _retry_owner_arguments(claimed):
    return (
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        claimed.processing_cycle_id,
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    "failure_code",
    ["ms2_http_503", "ms2_invalid_response"],
)
@pytest.mark.asyncio
async def test_transient_retry_releases_owner_and_preserves_cycle_and_original_pdf(
    testing_context, monkeypatch, failure_code
):
    db, resources = testing_context
    document, claimed, now, cycle_id = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claimed)
    )
    assert attempt_number == 1
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})
    upload_fields = {
        field: before[field]
        for field in (
            "upload_owner_id",
            "upload_lease_until",
            "upload_fencing_token",
        )
    }
    await collection.update_one(
        {"_id": document["document_id"]},
        {
            "$set": {
                "last_error": "previous-safe-code",
                "error_message": "mensaje transitorio obsoleto",
                "content": "stale output",
                "page_count": 7,
                "completed_at": None,
                "failed_at": None,
                "updated_at": now + timedelta(seconds=5),
            }
        },
    )
    before = await collection.find_one({"_id": document["document_id"]})
    proposed_retry = now + timedelta(seconds=8)

    released = await repository.schedule_transient_retry(
        *_retry_owner_arguments(claimed),
        attempt_number,
        failure_code,
        proposed_retry,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert released is True
    expected = dict(before)
    expected.update(
        {
            "status": DocumentStatus.PENDING.value,
            "next_retry_at": proposed_retry.astimezone(timezone.utc).replace(
                tzinfo=None
            ),
            "last_error": failure_code,
        }
    )
    removed_fields = (
        "worker_id",
        "fencing_token",
        "lease_until",
        "heartbeat_at",
        "error_message",
        "completed_at",
        "failed_at",
        "content",
        "page_count",
    )
    for field in removed_fields:
        expected.pop(field)
    assert after == expected
    assert _normalize_datetime(after["updated_at"]) == now + timedelta(seconds=5)
    assert after["attempt_count"] == 1
    assert _normalize_datetime(after["last_attempt_at"]) == now
    assert after["processing_cycle_id"] == cycle_id
    assert after["processing_cycle_started_at"] == before["processing_cycle_started_at"]
    for field, value in upload_fields.items():
        assert after[field] == value
    assert after["file_id"] == document["file_id"]
    assert after["checksum"] == document["checksum"]
    assert await GridFSRepository(db).read(document["file_id"]) == document["pdf_bytes"]


@pytest.mark.integration
@pytest.mark.parametrize(
    "counter_case",
    [
        "missing",
        "zero",
        "positive",
    ],
)
@pytest.mark.asyncio
async def test_circuit_open_release_preserves_counter_timestamp_and_last_error(
    testing_context, monkeypatch, counter_case
):
    db, resources = testing_context
    initial_count = 2 if counter_case == "positive" else 0
    document, claimed, now, cycle_id = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=initial_count
    )
    collection = db[settings.mongo_collection]
    if counter_case == "missing":
        await collection.update_one(
            {"_id": document["document_id"]},
            {
                "$unset": {
                    "attempt_count": "",
                    "last_attempt_at": "",
                    "last_error": "",
                }
            },
        )
        expected_count = 0
    elif counter_case == "positive":
        await collection.update_one(
            {"_id": document["document_id"]},
            {
                "$set": {
                    "last_attempt_at": now + timedelta(seconds=3),
                    "last_error": "ms2_http_429",
                }
            },
        )
        expected_count = initial_count
    else:
        await collection.update_one(
            {"_id": document["document_id"]},
            {"$set": {"last_error": "ms2_timeout"}},
        )
        expected_count = 0
    before = await collection.find_one({"_id": document["document_id"]})
    previous_attempt = before.get("last_attempt_at", MISSING)
    previous_error = before.get("last_error", MISSING)

    proposed_retry = now + timedelta(seconds=12)
    released = await ProcessingRepository(db).release_for_circuit_open(
        *_retry_owner_arguments(claimed),
        expected_count,
        proposed_retry,
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert released is True
    assert after["status"] == DocumentStatus.PENDING.value
    assert _normalize_datetime(after["next_retry_at"]) == proposed_retry
    if "attempt_count" in before:
        assert after["attempt_count"] == before["attempt_count"]
    else:
        assert "attempt_count" not in after
    assert after.get("last_attempt_at", MISSING) == previous_attempt
    assert after.get("last_error", MISSING) == previous_error
    if previous_error is MISSING:
        assert "last_error" not in after
    assert after["processing_cycle_id"] == cycle_id
    assert after["processing_cycle_started_at"] == before["processing_cycle_started_at"]
    assert after["file_id"] == document["file_id"]
    assert after["checksum"] == document["checksum"]
    assert await GridFSRepository(db).read(document["file_id"]) == document["pdf_bytes"]
    for field in ("worker_id", "fencing_token", "lease_until", "heartbeat_at"):
        assert field not in after


@pytest.mark.integration
@pytest.mark.parametrize(
    ("proposed_delta", "expected_delta"),
    [
        (timedelta(minutes=9, seconds=59), timedelta(minutes=9, seconds=59)),
        (timedelta(minutes=10), timedelta(minutes=10)),
        (timedelta(minutes=12), timedelta(minutes=10)),
    ],
    ids=["before-deadline", "at-deadline", "after-deadline"],
)
@pytest.mark.asyncio
async def test_retry_schedule_clamps_proposed_instant_to_cycle_deadline(
    testing_context, monkeypatch, proposed_delta, expected_delta
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claimed)
    )
    deadline = now + timedelta(minutes=10)
    proposed = now + proposed_delta
    assert now < proposed
    before = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert _normalize_datetime(now) == FIXED_NOW
    assert before["status"] == DocumentStatus.PROCESSING.value
    assert before["attempt_count"] == attempt_number == 1
    assert before["processing_cycle_id"] == claimed.processing_cycle_id
    assert before["processing_cycle_started_at"] == now.replace(tzinfo=None)
    assert _normalize_datetime(before["lease_until"]) >= now

    released = await repository.schedule_transient_retry(
        *_retry_owner_arguments(claimed),
        attempt_number,
        "ms2_timeout",
        proposed,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert released is True
    assert _normalize_datetime(persisted["next_retry_at"]) == now + expected_delta


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retry_date_is_clamped_to_deadline_then_claimed_and_exhausted(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, cycle_id = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claimed)
    )
    assert attempt_number == 1
    deadline = now + timedelta(minutes=10)
    before = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert _normalize_datetime(now) == FIXED_NOW
    assert before["status"] == DocumentStatus.PROCESSING.value
    assert before["attempt_count"] == attempt_number
    assert before["processing_cycle_id"] == cycle_id
    assert before["processing_cycle_started_at"] == now.replace(tzinfo=None)
    assert _normalize_datetime(before["lease_until"]) >= now

    released = await repository.schedule_transient_retry(
        *_retry_owner_arguments(claimed),
        attempt_number,
        "ms2_timeout",
        deadline + timedelta(minutes=2),
    )

    collection = db[settings.mongo_collection]
    pending = await collection.find_one({"_id": document["document_id"]})
    assert released is True
    assert _normalize_datetime(pending["next_retry_at"]) == deadline
    assert pending["status"] == DocumentStatus.PENDING.value
    assert pending["processing_cycle_id"] == cycle_id
    assert await repository.claim_pending("too-early-worker") is None

    _freeze_claim_clock(monkeypatch, deadline)
    reclaimed = await repository.claim_pending("deadline-worker")
    assert reclaimed is not None
    assert reclaimed.id == str(document["document_id"])
    assert reclaimed.processing_cycle_id == cycle_id
    assert reclaimed.fencing_token != claimed.fencing_token
    assert await repository.record_ms2_attempt(
        reclaimed.id,
        reclaimed.worker_id,
        reclaimed.fencing_token,
        reclaimed.processing_cycle_id,
    ) is None
    assert await repository.fail_exhausted_processing(
        reclaimed.id,
        reclaimed.worker_id,
        reclaimed.fencing_token,
        reclaimed.processing_cycle_id,
    ) is True
    terminal = await collection.find_one({"_id": document["document_id"]})
    assert terminal["status"] == DocumentStatus.FAILED.value
    assert terminal["last_error"] == "cycle_window_exhausted"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retry_claim_is_ineligible_before_schedule_and_eligible_at_schedule(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, cycle_id = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claimed)
    )
    scheduled_at = now + timedelta(seconds=20)
    released = await repository.schedule_transient_retry(
        *_retry_owner_arguments(claimed),
        attempt_number,
        "ms2_connection_error",
        scheduled_at,
    )
    assert released is True

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert _normalize_datetime(persisted["next_retry_at"]) == scheduled_at
    assert await repository.claim_pending("early-worker") is None

    _freeze_claim_clock(monkeypatch, scheduled_at)
    reclaimed = await repository.claim_pending("eligible-worker")
    assert reclaimed is not None
    assert reclaimed.id == str(document["document_id"])
    assert reclaimed.processing_cycle_id == cycle_id
    assert reclaimed.fencing_token != claimed.fencing_token


@pytest.mark.integration
@pytest.mark.asyncio
async def test_circuit_open_release_races_attempt_authorization_atomically(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def release_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.release_for_circuit_open(
            *_retry_owner_arguments(claimed), 0, now + timedelta(seconds=5)
        )

    async def authorize_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.record_ms2_attempt(*_retry_owner_arguments(claimed))

    release_result, attempt_result = await asyncio.gather(
        release_after_barrier(),
        authorize_after_barrier(),
    )

    final = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    if release_result:
        assert attempt_result is None
        assert final["status"] == DocumentStatus.PENDING.value
        assert "worker_id" not in final
        assert "attempt_count" not in final or final["attempt_count"] == 0
    else:
        assert attempt_result == 1
        assert final["status"] == DocumentStatus.PROCESSING.value
        assert final["attempt_count"] == 1
        assert _normalize_datetime(final["last_attempt_at"]) == now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retry_release_races_terminal_completion_with_one_winner(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claimed)
    )
    barrier = asyncio.Barrier(2)

    # Esta carrera comprueba exclusión atómica; no recomienda liberar mientras
    # todavía pueda aceptarse el resultado de una llamada HTTP.
    async def release_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.release_for_circuit_open(
            *_retry_owner_arguments(claimed),
            attempt_number,
            now + timedelta(seconds=5),
        )

    async def complete_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.complete_processing(
            *_retry_owner_arguments(claimed),
            attempt_number,
            "accepted extraction",
            1,
        )

    release_result, completion_result = await asyncio.gather(
        release_after_barrier(),
        complete_after_barrier(),
    )

    final = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert release_result != completion_result
    if release_result:
        assert final["status"] == DocumentStatus.PENDING.value
        assert "worker_id" not in final
    else:
        assert final["status"] == DocumentStatus.COMPLETED.value
        assert final["content"] == "accepted extraction"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_previous_owner_cannot_write_after_retry_claim_is_replaced(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, cycle_id = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0
    )
    repository = ProcessingRepository(db)
    attempt_number = await repository.record_ms2_attempt(
        *_retry_owner_arguments(old_claim)
    )
    scheduled_at = now + timedelta(seconds=5)
    assert await repository.schedule_transient_retry(
        *_retry_owner_arguments(old_claim),
        attempt_number,
        "ms2_http_504",
        scheduled_at,
    ) is True
    _freeze_claim_clock(monkeypatch, scheduled_at)
    new_claim = await repository.claim_pending("replacement-worker")
    assert new_claim is not None
    assert new_claim.fencing_token != old_claim.fencing_token
    assert new_claim.processing_cycle_id == cycle_id
    before = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert await repository.renew_processing_lease(
        old_claim.id, old_claim.worker_id, old_claim.fencing_token
    ) is False
    assert await repository.record_ms2_attempt(
        *_retry_owner_arguments(old_claim)
    ) is None
    assert await repository.complete_processing(
        *_retry_owner_arguments(old_claim),
        attempt_number,
        "stale result",
        1,
    ) is False
    assert await repository.fail_processing(
        *_retry_owner_arguments(old_claim),
        attempt_number,
        "pdf_unprocessable",
    ) is False
    assert await repository.fail_exhausted_processing(
        *_retry_owner_arguments(old_claim)
    ) is False
    assert await repository.release_for_circuit_open(
        *_retry_owner_arguments(old_claim),
        attempt_number,
        scheduled_at + timedelta(seconds=5),
    ) is False
    assert await repository.schedule_transient_retry(
        *_retry_owner_arguments(old_claim),
        attempt_number,
        "ms2_http_504",
        scheduled_at + timedelta(seconds=5),
    ) is False
    after = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_transient_retry_rejects_fifth_attempt_and_incoherent_attempt_metadata(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=5
    )
    collection = db[settings.mongo_collection]
    await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"last_attempt_at": now}},
    )
    before = await collection.find_one({"_id": document["document_id"]})

    exhausted = await ProcessingRepository(db).schedule_transient_retry(
        *_retry_owner_arguments(claimed),
        5,
        "ms2_http_500",
        now + timedelta(seconds=8),
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert exhausted is False
    assert after == before

    exhausted_open = await ProcessingRepository(db).release_for_circuit_open(
        *_retry_owner_arguments(claimed),
        5,
        now + timedelta(seconds=8),
    )
    exhausted_open_after = await collection.find_one(
        {"_id": document["document_id"]}
    )
    assert exhausted_open is False
    assert exhausted_open_after == before

    await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"attempt_count": "3"}},
    )
    await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"last_attempt_at": now}},
    )
    malformed_before = await collection.find_one(
        {"_id": document["document_id"]}
    )
    malformed = await ProcessingRepository(db).release_for_circuit_open(
        *_retry_owner_arguments(claimed),
        3,
        now + timedelta(seconds=8),
    )
    malformed_after = await collection.find_one(
        {"_id": document["document_id"]}
    )
    assert malformed is False
    assert malformed_after == malformed_before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_fourth_transient_attempt_can_be_released_and_stale_counter_cannot(
    testing_context, monkeypatch
):
    db, resources = testing_context
    repository = ProcessingRepository(db)
    doc_four, claim_four, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=3, worker_id="retry-fourth"
    )
    attempt_four = await repository.record_ms2_attempt(
        *_retry_owner_arguments(claim_four)
    )
    assert attempt_four == 4
    assert await repository.schedule_transient_retry(
        *_retry_owner_arguments(claim_four),
        4,
        "ms2_http_503",
        now + timedelta(seconds=8),
    ) is True
    persisted_four = await db[settings.mongo_collection].find_one(
        {"_id": doc_four["document_id"]}
    )
    assert persisted_four["status"] == DocumentStatus.PENDING.value
    assert persisted_four["attempt_count"] == 4

    doc_stale, claim_stale, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=0, worker_id="retry-stale-counter"
    )
    assert await repository.record_ms2_attempt(
        *_retry_owner_arguments(claim_stale)
    ) == 1
    before = await db[settings.mongo_collection].find_one(
        {"_id": doc_stale["document_id"]}
    )

    stale_release = await repository.release_for_circuit_open(
        *_retry_owner_arguments(claim_stale),
        0,
        now + timedelta(seconds=8),
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": doc_stale["document_id"]}
    )
    assert stale_release is False
    assert after == before


@pytest.mark.integration
@pytest.mark.parametrize("operation", ["schedule_transient_retry", "release_for_circuit_open"])
@pytest.mark.asyncio
async def test_retry_operations_reject_exactly_exhausted_cycle_without_mutation(
    testing_context, monkeypatch, operation
):
    db, resources = testing_context
    document, claimed, now, _ = await _claim_processing_document(
        db, resources, monkeypatch, attempt_count=2, worker_id=f"window-{operation}"
    )
    started_at = now - timedelta(minutes=10)
    retry_at = now + timedelta(seconds=30)
    updated = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {
            "$set": {
                "processing_cycle_started_at": started_at,
                "last_attempt_at": now + timedelta(seconds=5),
                "next_retry_at": retry_at,
            }
        },
    )
    assert updated.matched_count == 1
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})
    assert before["status"] == DocumentStatus.PROCESSING.value
    assert before["processing_cycle_id"] == claimed.processing_cycle_id
    assert before["processing_cycle_started_at"] == started_at.replace(tzinfo=None)
    assert before["attempt_count"] == 2
    assert isinstance(before["last_attempt_at"], datetime)
    assert _normalize_datetime(before["lease_until"]) >= now
    assert before["worker_id"] == claimed.worker_id
    assert before["fencing_token"] == claimed.fencing_token
    assert before["next_retry_at"] == retry_at.replace(tzinfo=None)

    if operation == "schedule_transient_retry":
        result = await ProcessingRepository(db).schedule_transient_retry(
            *_retry_owner_arguments(claimed),
            2,
            "ms2_timeout",
            retry_at,
        )
    else:
        result = await ProcessingRepository(db).release_for_circuit_open(
            *_retry_owner_arguments(claimed),
            2,
            retry_at,
        )

    after = await collection.find_one({"_id": document["document_id"]})
    assert result is False
    assert after == before


@pytest.mark.parametrize(
    ("case", "set_fields", "unset_fields"),
    [
        ("both-absent", {}, ("processing_cycle_id", "processing_cycle_started_at")),
        ("id-without-start", {"processing_cycle_id": "cycle-id"}, ("processing_cycle_started_at",)),
        ("id-with-null-start", {"processing_cycle_started_at": None}, ()),
        ("start-without-id", {"processing_cycle_started_at": FIXED_NOW}, ("processing_cycle_id",)),
        ("start-with-null-id", {"processing_cycle_id": None}, ()),
        ("empty-id", {"processing_cycle_id": ""}, ()),
        ("array-id-containing-string", {"processing_cycle_id": ["cycle-id"]}, ()),
        ("integer-id", {"processing_cycle_id": 7}, ()),
        ("string-date", {"processing_cycle_started_at": "2026-11-25"}, ()),
        ("array-date-containing-date", {"processing_cycle_started_at": [FIXED_NOW]}, ()),
        (
            "future-date",
            {"processing_cycle_started_at": FIXED_NOW + timedelta(seconds=1)},
            (),
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_recovery_rejects_inconsistent_cycles_without_mutation(
    testing_context, monkeypatch, case, set_fields, unset_fields
):
    db, resources = testing_context
    document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id=f"expired-owner-{case}"
    )
    collection = db[settings.mongo_collection]
    if set_fields:
        result = await collection.update_one(
            {"_id": document["document_id"]}, {"$set": set_fields}
        )
        assert result.matched_count == 1
    await _unset_raw_fields(db, document["document_id"], *unset_fields)
    before = await collection.find_one({"_id": document["document_id"]})

    try:
        recovered = await ProcessingRepository(db).recover_expired_processing(
            f"recovery-inconsistent-{case}"
        )
    except Exception as error:
        recovered = error

    after = await collection.find_one({"_id": document["document_id"]})
    assert (recovered is None, after == before) == (True, True), (
        f"inconsistent cycle {case!r} must not be recovered or mutated"
    )


@pytest.mark.parametrize(
    ("case", "status", "old_worker_id", "eligible"),
    [
        ("expired-other-worker", DocumentStatus.PROCESSING.value, "old", True),
        ("expired-worker-missing", DocumentStatus.PROCESSING.value, MISSING, True),
        ("expired-worker-null", DocumentStatus.PROCESSING.value, None, True),
        ("expired-same-worker", DocumentStatus.PROCESSING.value, "requester", False),
        ("non-processing", DocumentStatus.PENDING.value, "old", False),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_applies_worker_and_status_eligibility(
    testing_context,
    monkeypatch,
    case,
    status,
    old_worker_id,
    eligible,
):
    db, resources = testing_context
    _, _, now, _, _ = await _prepare_expired_processing_document(
        db,
        resources,
        monkeypatch,
        status=status,
        old_worker_id=old_worker_id,
    )
    requester = "requester" if case == "expired-same-worker" else "new-worker"

    recovered = await ProcessingRepository(db).recover_expired_processing(requester)

    assert (recovered is not None) is eligible
    assert now == FIXED_NOW


@pytest.mark.parametrize("lease_delta", [timedelta(seconds=10), timedelta(0)])
@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_rejects_live_and_exact_boundary_leases(
    testing_context, monkeypatch, lease_delta
):
    db, resources = testing_context
    document, _, now, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner"
    )
    collection = db[settings.mongo_collection]
    lease_until = now + lease_delta
    updated = await collection.update_one(
        {"_id": document["document_id"], "checksum": document["checksum"]},
        {"$set": {"lease_until": lease_until}},
    )
    assert updated.matched_count == 1
    before = await collection.find_one({"_id": document["document_id"]})

    recovered = await ProcessingRepository(db).recover_expired_processing(
        "new-worker"
    )

    after = await collection.find_one({"_id": document["document_id"]})
    assert recovered is None
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_recovery_has_one_winner_and_fences_old_owner(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner"
    )
    first_repository = ProcessingRepository(db)
    second_repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def recover_after_barrier(repository, worker_id):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.recover_expired_processing(worker_id)

    first, second = await asyncio.gather(
        recover_after_barrier(first_repository, "recovery-worker-a"),
        recover_after_barrier(second_repository, "recovery-worker-b"),
    )

    winners = [result for result in (first, second) if result is not None]
    assert len(winners) == 1
    winner = winners[0]
    loser_result = second if first is not None else first
    assert loser_result is None
    assert winner.worker_id in {"recovery-worker-a", "recovery-worker-b"}
    assert winner.fencing_token != old_claim.fencing_token

    collection = db[settings.mongo_collection]
    persisted = await collection.find_one({"_id": document["document_id"]})
    assert persisted["worker_id"] == winner.worker_id
    assert persisted["fencing_token"] == winner.fencing_token
    assert winner.fencing_token == persisted["fencing_token"]
    assert _normalize_datetime(persisted["lease_until"]) == now + timedelta(
        seconds=60
    )
    assert await first_repository.renew_processing_lease(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
    ) is False
    assert await first_repository.renew_processing_lease(
        winner.id,
        winner.worker_id,
        winner.fencing_token,
    ) is True
    assert await second_repository.recover_expired_processing(
        "recovery-worker-loser"
    ) is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_selects_oldest_lease_before_creation_order(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)

    newer_document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner-newer"
    )
    older_document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner-older"
    )
    collection = db[settings.mongo_collection]
    older_lease = now - timedelta(seconds=20)
    newer_lease = now - timedelta(seconds=5)
    await collection.update_one(
        {"_id": newer_document["document_id"]},
        {"$set": {"lease_until": newer_lease}},
    )
    await collection.update_one(
        {"_id": older_document["document_id"]},
        {"$set": {"lease_until": older_lease}},
    )

    recovered = await ProcessingRepository(db).recover_expired_processing(
        "lease-order-worker"
    )

    assert recovered is not None
    assert recovered.id == str(older_document["document_id"])
    assert _normalize_datetime(recovered.lease_until) == _normalize_datetime(
        now + timedelta(seconds=60)
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_breaks_lease_ties_by_object_id(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)

    first_document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="tie-owner-first"
    )
    second_document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="tie-owner-second"
    )
    collection = db[settings.mongo_collection]
    tied_lease = now - timedelta(seconds=10)
    for document in (first_document, second_document):
        updated = await collection.update_one(
            {"_id": document["document_id"]},
            {"$set": {"lease_until": tied_lease}},
        )
        assert updated.matched_count == 1

    expected_document_id = min(
        first_document["document_id"],
        second_document["document_id"],
    )
    recovered = await ProcessingRepository(db).recover_expired_processing(
        "lease-tie-worker"
    )

    assert recovered is not None
    assert recovered.id == str(expected_document_id)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recover_expired_processing_persists_dollar_prefixed_worker_id(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, _, _, _, _ = await _prepare_expired_processing_document(
        db, resources, monkeypatch, old_worker_id="expired-owner"
    )
    worker_id = "$recovery-worker"

    recovered = await ProcessingRepository(db).recover_expired_processing(worker_id)

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"], "checksum": document["checksum"]}
    )
    assert recovered is not None
    assert recovered.worker_id == worker_id
    assert persisted["worker_id"] == worker_id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_authorizes_five_attempts_then_rejects_sixth(
    testing_context, monkeypatch
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(db, resources)
    repository = ProcessingRepository(db)

    returned_counts = []
    for expected_count in range(1, 6):
        result = await repository.record_ms2_attempt(
            str(fixture["document_id"]),
            fixture["worker_id"],
            fixture["fencing_token"],
            fixture["processing_cycle_id"],
        )
        assert result == expected_count
        returned_counts.append(result)

    collection = db[settings.mongo_collection]
    before_sixth = await collection.find_one({"_id": fixture["document_id"]})
    rejected = await repository.record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )
    after_sixth = await collection.find_one({"_id": fixture["document_id"]})

    assert returned_counts == [1, 2, 3, 4, 5]
    assert rejected is None
    assert after_sixth == before_sixth
    assert after_sixth["attempt_count"] == 5
    assert _normalize_datetime(after_sixth["last_attempt_at"]) == now
    assert _normalize_datetime(after_sixth["updated_at"]) == now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_treats_missing_counter_as_zero(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=MISSING,
    )

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result == 1
    assert persisted["attempt_count"] == 1


@pytest.mark.parametrize(
    ("case", "attempt_count", "expected_type"),
    [
        ("bson-int32", 0, int),
        ("bson-int64", Int64(0), Int64),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_accepts_bson_integer_counters(
    testing_context, monkeypatch, case, attempt_count, expected_type
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
    )

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result == 1
    assert type(persisted["attempt_count"]) is expected_type
    assert persisted["attempt_count"] == 1


@pytest.mark.parametrize(
    ("case", "fields"),
    [
        ("wrong-status", {"status": DocumentStatus.PENDING.value}),
        ("array-status", {"status": [DocumentStatus.PROCESSING.value]}),
        ("wrong-worker", {"worker_id": "other-worker"}),
        ("array-worker-containing-owner", {"worker_id": ["attempt-worker"]}),
        ("null-worker", {"worker_id": None}),
        ("wrong-fencing-token", {"fencing_token": "stale-token"}),
        (
            "array-fencing-token-containing-current",
            {"fencing_token": ["attempt-fencing-token"]},
        ),
        ("null-fencing-token", {"fencing_token": None}),
        ("wrong-cycle-id", {"processing_cycle_id": "different-cycle"}),
        (
            "array-cycle-id-containing-current",
            {"processing_cycle_id": ["attempt-cycle-id"]},
        ),
        ("empty-cycle-id", {"processing_cycle_id": ""}),
        ("integer-cycle-id", {"processing_cycle_id": 7}),
        ("expired-lease", {"lease_until": FIXED_NOW - timedelta(milliseconds=1)}),
        ("string-lease", {"lease_until": "2026-11-25T12:00:00Z"}),
        ("array-lease-containing-date", {"lease_until": [FIXED_NOW]}),
        ("null-lease", {"lease_until": None}),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_rejects_invalid_ownership_without_mutation(
    testing_context, monkeypatch, case, fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields=fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is None, f"ownership case {case!r} must not authorize an attempt"
    assert after == before


@pytest.mark.parametrize(
    ("case", "started_at", "eligible", "unset_fields"),
    [
        ("cycle-started-now", FIXED_NOW, True, ()),
        (
            "one-millisecond-before-window-end",
            FIXED_NOW - timedelta(minutes=10) + timedelta(milliseconds=1),
            True,
            (),
        ),
        (
            "exact-window-end",
            FIXED_NOW - timedelta(minutes=10),
            False,
            (),
        ),
        (
            "one-millisecond-after-window-end",
            FIXED_NOW - timedelta(minutes=10) - timedelta(milliseconds=1),
            False,
            (),
        ),
        (
            "future-cycle-start",
            FIXED_NOW + timedelta(milliseconds=1),
            False,
            (),
        ),
        ("null-cycle-start", None, False, ()),
        ("wrong-type-cycle-start", "2026-11-25T11:00:00Z", False, ()),
        (
            "array-cycle-start-containing-date",
            [FIXED_NOW - timedelta(minutes=1)],
            False,
            (),
        ),
        ("missing-cycle-start", MISSING, False, ("processing_cycle_started_at",)),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_enforces_cycle_window_boundaries(
    testing_context, monkeypatch, case, started_at, eligible, unset_fields
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    fields = {}
    if started_at is not MISSING:
        fields["processing_cycle_started_at"] = started_at
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields=fields,
        unset_fields=unset_fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    if eligible:
        assert result == 1, case
        assert after["attempt_count"] == 1
        assert _normalize_datetime(after["last_attempt_at"]) == now
    else:
        assert result is None, case
        assert after == before


@pytest.mark.parametrize(
    ("case", "attempt_count"),
    [
        ("explicit-null", None),
        ("negative", -1),
        ("five", 5),
        ("greater-than-five", 6),
        ("boolean-true", True),
        ("boolean-false", False),
        ("numeric-string", "0"),
        ("double-zero", 0.0),
        ("decimal128-zero", Decimal128("0")),
        ("array-containing-zero", [0]),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_rejects_invalid_counters_without_mutation(
    testing_context, monkeypatch, case, attempt_count
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is None, f"attempt_count case {case!r} must be rejected"
    assert after == before


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("last_attempt_at", "not-a-date"),
        ("last_attempt_at", False),
        ("last_attempt_at", 0),
        ("last_attempt_at", [FIXED_NOW]),
        ("updated_at", "not-a-date"),
        ("updated_at", False),
        ("updated_at", 0),
        ("updated_at", [FIXED_NOW]),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_rejects_invalid_timestamp_types_without_repair(
    testing_context, monkeypatch, field, value
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields={field: value},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is None
    assert after == before


@pytest.mark.parametrize(
    ("case", "field", "value", "expected"),
    [
        ("missing-last-attempt", "last_attempt_at", MISSING, FIXED_NOW),
        ("null-last-attempt", "last_attempt_at", None, FIXED_NOW),
        (
            "past-last-attempt",
            "last_attempt_at",
            FIXED_NOW - timedelta(seconds=5),
            FIXED_NOW,
        ),
        ("equal-last-attempt", "last_attempt_at", FIXED_NOW, FIXED_NOW),
        (
            "future-last-attempt",
            "last_attempt_at",
            FIXED_NOW + timedelta(seconds=5),
            FIXED_NOW + timedelta(seconds=5),
        ),
        ("missing-updated-at", "updated_at", MISSING, FIXED_NOW),
        ("null-updated-at", "updated_at", None, FIXED_NOW),
        (
            "past-updated-at",
            "updated_at",
            FIXED_NOW - timedelta(seconds=5),
            FIXED_NOW,
        ),
        ("equal-updated-at", "updated_at", FIXED_NOW, FIXED_NOW),
        (
            "future-updated-at",
            "updated_at",
            FIXED_NOW + timedelta(seconds=5),
            FIXED_NOW + timedelta(seconds=5),
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_preserves_monotonic_valid_timestamps(
    testing_context, monkeypatch, case, field, value, expected
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fields = {} if value is MISSING else {field: value}
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields=fields,
        unset_fields=(field,) if value is MISSING else (),
    )

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result == 1, case
    assert _normalize_datetime(persisted["last_attempt_at"]) == (
        expected if field == "last_attempt_at" else FIXED_NOW
    )
    assert _normalize_datetime(persisted["updated_at"]) == (
        expected if field == "updated_at" else FIXED_NOW
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_does_not_regress_after_older_clock_capture(
    testing_context, monkeypatch
):
    db, resources = testing_context
    later_now = FIXED_NOW + timedelta(seconds=3)
    captured_times = iter((later_now, FIXED_NOW))

    class SequencedDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return next(captured_times)

    monkeypatch.setattr(processing_repository, "datetime", SequencedDateTime)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields={
            "lease_until": FIXED_NOW + timedelta(minutes=1),
            "last_attempt_at": FIXED_NOW - timedelta(seconds=2),
            "updated_at": FIXED_NOW - timedelta(seconds=1),
        },
    )
    repository = ProcessingRepository(db)

    first = await repository.record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )
    second = await repository.record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert (first, second) == (1, 2)
    assert _normalize_datetime(persisted["last_attempt_at"]) == later_now
    assert _normalize_datetime(persisted["updated_at"]) == later_now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_preserves_every_non_authorized_field(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fields = {
        "file_id": ObjectId(),
        "heartbeat_at": FIXED_NOW - timedelta(seconds=8),
        "next_retry_at": FIXED_NOW + timedelta(minutes=2),
        "last_error": "previous error",
        "error_message": "public error",
        "content": "existing content",
        "page_count": 7,
        "completed_at": None,
        "failed_at": None,
        "upload_owner_id": "upload-owner",
        "upload_lease_until": FIXED_NOW + timedelta(minutes=10),
        "upload_fencing_token": "upload-fencing",
    }
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
        fields=fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    authorized_fields = {"attempt_count", "last_attempt_at", "updated_at"}
    assert result == 1
    assert {
        key: value for key, value in after.items() if key not in authorized_fields
    } == {
        key: value for key, value in before.items() if key not in authorized_fields
    }
    assert after["attempt_count"] == 1
    assert _normalize_datetime(after["last_attempt_at"]) == FIXED_NOW
    assert _normalize_datetime(after["updated_at"]) == FIXED_NOW


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_returns_none_for_missing_document(
    testing_context, monkeypatch
):
    db, _ = testing_context
    _freeze_claim_clock(monkeypatch)

    result = await ProcessingRepository(db).record_ms2_attempt(
        str(ObjectId()),
        "worker-a",
        "fencing-a",
        "cycle-a",
    )

    assert result is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_record_ms2_attempt_rejects_stale_owner_after_real_recovery(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, cycle_id, _ = (
        await _prepare_expired_processing_document(
            db,
            resources,
            monkeypatch,
            old_worker_id="attempt-old-owner",
        )
    )
    collection = db[settings.mongo_collection]
    reset = await collection.update_one(
        {"_id": document["document_id"]},
        {"$set": {"attempt_count": 0}},
    )
    assert reset.matched_count == 1
    repository = ProcessingRepository(db)

    recovered = await repository.recover_expired_processing("attempt-new-owner")
    assert recovered is not None
    assert recovered.fencing_token != old_claim.fencing_token
    assert recovered.processing_cycle_id == cycle_id

    before_stale_attempt = await collection.find_one(
        {"_id": document["document_id"]}
    )
    stale_result = await repository.record_ms2_attempt(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        cycle_id,
    )
    after_stale_attempt = await collection.find_one(
        {"_id": document["document_id"]}
    )
    new_owner_result = await repository.record_ms2_attempt(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
    )

    persisted = await collection.find_one({"_id": document["document_id"]})
    assert stale_result is None
    assert after_stale_attempt == before_stale_attempt
    assert new_owner_result == 1
    assert persisted["attempt_count"] == 1
    assert _normalize_datetime(persisted["lease_until"]) > now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_record_ms2_attempts_with_one_slot_have_one_winner(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=4,
    )
    barrier = asyncio.Barrier(2)
    repository = ProcessingRepository(db)

    async def record_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.record_ms2_attempt(
            str(fixture["document_id"]),
            fixture["worker_id"],
            fixture["fencing_token"],
            fixture["processing_cycle_id"],
        )

    first, second = await asyncio.gather(
        record_after_barrier(),
        record_after_barrier(),
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert sorted(result for result in (first, second) if result is not None) == [5]
    assert sum(result is None for result in (first, second)) == 1
    assert persisted["attempt_count"] == 5


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_record_ms2_attempts_never_exceed_five(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=0,
    )
    barrier = asyncio.Barrier(8)
    repository = ProcessingRepository(db)

    async def record_after_barrier():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.record_ms2_attempt(
            str(fixture["document_id"]),
            fixture["worker_id"],
            fixture["fencing_token"],
            fixture["processing_cycle_id"],
        )

    results = await asyncio.gather(
        *(record_after_barrier() for _ in range(8))
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    successful = [result for result in results if result is not None]
    assert sorted(successful) == [1, 2, 3, 4, 5]
    assert sum(result is None for result in results) == 3
    assert persisted["attempt_count"] == 5


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_persists_result_and_keeps_original_gridfs_pdf(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )

    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": document["document_id"]})
    chunks_before = await db["fs.chunks"].find(
        {"files_id": document["file_id"]}
    ).sort("n", 1).to_list(length=None)
    completed = await ProcessingRepository(db).complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "Texto extraído del PDF",
        1,
    )

    persisted = await collection.find_one({"_id": document["document_id"]})
    expected = dict(before)
    expected.update(
        {
            "status": DocumentStatus.COMPLETED.value,
            "content": "Texto extraído del PDF",
            "page_count": 1,
            "completed_at": before["last_attempt_at"],
            "updated_at": before["last_attempt_at"],
            "original_cleanup_status": "pending",
            "original_deleted_at": None,
        }
    )
    for field in (
        "lease_until",
        "next_retry_at",
        "error_message",
        "last_error",
        "failed_at",
    ):
        expected.pop(field, None)
    chunks_after = await db["fs.chunks"].find(
        {"files_id": document["file_id"]}
    ).sort("n", 1).to_list(length=None)
    gridfs_file = await GridFSRepository(db).stat(document["file_id"])

    assert completed is True
    assert persisted == expected
    assert _normalize_datetime(persisted["completed_at"]) == now
    assert _normalize_datetime(persisted["updated_at"]) == now
    assert persisted["attempt_count"] == attempt_number == 1
    assert persisted["processing_cycle_id"] == cycle_id
    assert _normalize_datetime(persisted["processing_cycle_started_at"]) == now
    assert _normalize_datetime(persisted["last_attempt_at"]) == now
    assert "lease_until" not in persisted
    assert "next_retry_at" not in persisted
    assert "error_message" not in persisted
    assert "last_error" not in persisted
    assert "failed_at" not in persisted
    assert persisted["worker_id"] == claimed.worker_id
    assert persisted["fencing_token"] == claimed.fencing_token
    assert _normalize_datetime(persisted["heartbeat_at"]) == now
    assert persisted["file_id"] == document["file_id"]
    assert persisted["original_cleanup_status"] == "pending"
    assert persisted["original_deleted_at"] is None
    assert gridfs_file is not None
    assert await GridFSRepository(db).read(document["file_id"]) == document["pdf_bytes"]
    assert chunks_after == chunks_before


@pytest.mark.parametrize(
    ("case", "fields", "unset_fields"),
    [
        ("cleanup-fields-missing", {}, ()),
        (
            "cleanup-fields-explicit-null",
            {
                "original_cleanup_status": None,
                "original_deleted_at": None,
            },
            (),
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_accepts_missing_or_null_cleanup_fields(
    testing_context, monkeypatch, case, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields=fields,
        unset_fields=unset_fields,
    )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    assert result is True, case
    assert persisted["original_cleanup_status"] == "pending"
    assert persisted["original_deleted_at"] is None


@pytest.mark.parametrize(
    ("case", "fields", "unset_fields"),
    [
        ("cleanup-pending", {"original_cleanup_status": "pending"}, ()),
        ("cleanup-completed", {"original_cleanup_status": "completed"}, ()),
        ("cleanup-status-number", {"original_cleanup_status": 7}, ()),
        ("cleanup-status-array", {"original_cleanup_status": ["pending"]}, ()),
        ("deleted-at-present", {"original_deleted_at": FIXED_NOW}, ()),
        ("deleted-at-string", {"original_deleted_at": "not-a-date"}, ()),
        ("deleted-at-array", {"original_deleted_at": [FIXED_NOW]}, ()),
        ("file-id-missing", {}, ("file_id",)),
        ("file-id-null", {"file_id": None}, ()),
        ("file-id-string", {"file_id": "not-an-object-id"}, ()),
        ("file-id-array", {"file_id": [ObjectId()]}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_rejects_existing_cleanup_state_or_invalid_file_id(
    testing_context, monkeypatch, case, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields=fields,
        unset_fields=unset_fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )
    after = await collection.find_one({"_id": fixture["document_id"]})

    assert result is False, case
    assert after == before


@pytest.mark.parametrize(
    ("content", "page_count"),
    [
        ("", 0),
        ("Texto Unicode: café, 東京, 😀", 0),
        ("línea uno\nlínea dos\nlínea tres", 2),
        ("$content debe persistirse literalmente", 1),
        ("$$ROOT tampoco es una expresión", 1),
        ("comillas: ' \" ; dólar: $ ; backslash: \\", 1),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_persists_exact_content_without_normalization(
    testing_context, monkeypatch, content, page_count
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )

    completed = await ProcessingRepository(db).complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        content,
        page_count,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert completed is True
    assert persisted["content"] == content
    assert persisted["page_count"] == page_count


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_allows_the_fifth_authorized_attempt(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, now, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(
            db,
            resources,
            monkeypatch,
            attempt_count=4,
        )
    )

    completed = await ProcessingRepository(db).complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "quinto intento",
        1,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert completed is True
    assert attempt_number == persisted["attempt_count"] == 5
    assert persisted["content"] == "quinto intento"
    assert _normalize_datetime(persisted["completed_at"]) == now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_allows_completion_after_ten_minutes_with_live_lease(
    testing_context, monkeypatch
):
    db, resources = testing_context
    completion_now = FIXED_NOW + timedelta(minutes=11)
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(
            db,
            resources,
            monkeypatch,
            now=FIXED_NOW,
        )
    )
    lease_until = completion_now + timedelta(seconds=1)
    lease_result = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": lease_until}},
    )
    assert lease_result.matched_count == 1

    class CompletionDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return completion_now

    monkeypatch.setattr(processing_repository, "datetime", CompletionDateTime)
    completed = await ProcessingRepository(db).complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "persistido después de la ventana de autorización",
        1,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert completed is True
    assert _normalize_datetime(persisted["completed_at"]) == completion_now
    assert persisted["attempt_count"] == attempt_number == 1


@pytest.mark.parametrize(
    ("case", "lease_until", "expected"),
    [
        ("lease-equal-now", FIXED_NOW, True),
        (
            "lease-one-millisecond-expired",
            FIXED_NOW - timedelta(milliseconds=1),
            False,
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_enforces_lease_boundary(
    testing_context, monkeypatch, case, lease_until, expected
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields={"lease_until": lease_until},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is expected, case
    if expected:
        assert after["status"] == DocumentStatus.COMPLETED.value
    else:
        assert after == before


@pytest.mark.parametrize(
    ("case", "updated_at", "expected_updated_at"),
    [
        ("missing", MISSING, FIXED_NOW),
        ("null", None, FIXED_NOW),
        (
            "future",
            FIXED_NOW + timedelta(minutes=2),
            FIXED_NOW + timedelta(minutes=2),
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_preserves_monotonic_updated_at(
    testing_context, monkeypatch, case, updated_at, expected_updated_at
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fields = {} if updated_at is MISSING else {"updated_at": updated_at}
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields=fields,
        unset_fields=("updated_at",) if updated_at is MISSING else (),
    )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        0,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is True, case
    assert _normalize_datetime(persisted["updated_at"]) == expected_updated_at
    assert _normalize_datetime(persisted["completed_at"]) == FIXED_NOW


@pytest.mark.parametrize(
    ("case", "fields"),
    [
        ("existing-completed-at", {"completed_at": FIXED_NOW - timedelta(seconds=1)}),
        ("existing-failed-at", {"failed_at": FIXED_NOW - timedelta(seconds=1)}),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_rejects_existing_terminal_timestamps(
    testing_context, monkeypatch, case, fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields=fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is False, case
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_accepts_missing_terminal_timestamps(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=1,
        unset_fields=("completed_at", "failed_at"),
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    assert "completed_at" not in before
    assert "failed_at" not in before

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado sin marcas terminales previas",
        1,
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is True
    assert after["status"] == DocumentStatus.COMPLETED.value
    assert after["content"] == "resultado sin marcas terminales previas"
    assert _normalize_datetime(after["completed_at"]) == FIXED_NOW
    assert "failed_at" not in after
    assert "lease_until" not in after
    assert after["processing_cycle_id"] == fixture["processing_cycle_id"]
    assert (
        _normalize_datetime(after["processing_cycle_started_at"])
        == _normalize_datetime(before["processing_cycle_started_at"])
    )
    assert after["attempt_count"] == before["attempt_count"] == 1


@pytest.mark.parametrize(
    ("case", "fields", "unset_fields"),
    [
        ("missing-document", {}, ()),
        ("wrong-status", {"status": DocumentStatus.PENDING.value}, ()),
        ("array-status", {"status": [DocumentStatus.PROCESSING.value]}, ()),
        ("wrong-worker", {"worker_id": "other-worker"}, ()),
        ("array-worker", {"worker_id": ["attempt-worker"]}, ()),
        ("null-worker", {"worker_id": None}, ()),
        ("wrong-fencing", {"fencing_token": "old-token"}, ()),
        ("array-fencing", {"fencing_token": ["attempt-fencing-token"]}, ()),
        ("wrong-cycle", {"processing_cycle_id": "old-cycle"}, ()),
        ("empty-cycle", {"processing_cycle_id": ""}, ()),
        ("integer-cycle", {"processing_cycle_id": 8}, ()),
        ("array-cycle", {"processing_cycle_id": ["attempt-cycle-id"]}, ()),
        ("missing-cycle", {}, ("processing_cycle_id",)),
        ("future-cycle-start", {"processing_cycle_started_at": FIXED_NOW + timedelta(milliseconds=1)}, ()),
        ("array-cycle-start", {"processing_cycle_started_at": [FIXED_NOW]}, ()),
        ("string-cycle-start", {"processing_cycle_started_at": "not-a-date"}, ()),
        ("missing-cycle-start", {}, ("processing_cycle_started_at",)),
        ("missing-lease", {}, ("lease_until",)),
        ("null-lease", {"lease_until": None}, ()),
        ("string-lease", {"lease_until": "not-a-date"}, ()),
        ("array-lease", {"lease_until": [FIXED_NOW]}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_rejects_invalid_ownership_without_mutation(
    testing_context, monkeypatch, case, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    if case == "missing-document":
        document_id = ObjectId()
        fixture = {
            "document_id": document_id,
            "worker_id": "attempt-worker",
            "fencing_token": "attempt-fencing-token",
            "processing_cycle_id": "attempt-cycle-id",
        }
        before = None
    else:
        fixture = await _insert_processing_completion_document(
            db,
            resources,
            fields=fields,
            unset_fields=unset_fields,
        )
        before = await db[settings.mongo_collection].find_one(
            {"_id": fixture["document_id"]}
        )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is False, f"case {case!r} must not complete"
    assert after == before


@pytest.mark.parametrize(
    ("case", "attempt_count", "attempt_number"),
    [
        ("older-attempt", 2, 1),
        ("zero-counter", 0, 1),
        ("counter-over-budget", 6, 1),
        ("missing-counter", MISSING, 1),
        ("null-counter", None, 1),
        ("boolean-counter", True, 1),
        ("double-counter", 1.0, 1),
        ("string-counter", "1", 1),
        ("array-counter", [1], 1),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_rejects_nonmatching_attempt_without_mutation(
    testing_context, monkeypatch, case, attempt_count, attempt_number
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=attempt_count,
    )
    before = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        attempt_number,
        "resultado",
        1,
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is False, f"attempt case {case!r} must not complete"
    assert after == before


@pytest.mark.parametrize(
    ("case", "fields", "unset_fields"),
    [
        ("missing-last-attempt", {}, ("last_attempt_at",)),
        ("null-last-attempt", {"last_attempt_at": None}, ()),
        ("string-last-attempt", {"last_attempt_at": "not-a-date"}, ()),
        ("bool-last-attempt", {"last_attempt_at": True}, ()),
        ("number-last-attempt", {"last_attempt_at": 1}, ()),
        ("array-last-attempt", {"last_attempt_at": [FIXED_NOW]}, ()),
        ("array-updated-at", {"updated_at": [FIXED_NOW]}, ()),
        ("string-updated-at", {"updated_at": "not-a-date"}, ()),
        ("bool-updated-at", {"updated_at": False}, ()),
        ("number-updated-at", {"updated_at": 1}, ()),
        ("array-completed-at", {"completed_at": [FIXED_NOW]}, ()),
        ("date-completed-at", {"completed_at": FIXED_NOW}, ()),
        ("array-failed-at", {"failed_at": [FIXED_NOW]}, ()),
        ("date-failed-at", {"failed_at": FIXED_NOW}, ()),
        ("array-next-retry", {"next_retry_at": [FIXED_NOW]}, ()),
        ("string-next-retry", {"next_retry_at": "not-a-date"}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_rejects_malformed_timestamps_without_mutation(
    testing_context, monkeypatch, case, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields=fields,
        unset_fields=unset_fields,
    )
    before = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        1,
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is False, f"timestamp case {case!r} must not complete"
    assert after == before


@pytest.mark.parametrize(
    ("case", "attempt_count", "expected_type"),
    [
        ("int32", 1, int),
        ("int64", Int64(1), Int64),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_accepts_bson_int32_and_int64_attempt_counts(
    testing_context, monkeypatch, case, attempt_count, expected_type
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=attempt_count,
    )

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "resultado",
        0,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is True, case
    assert type(persisted["attempt_count"]) is expected_type
    assert persisted["attempt_count"] == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_unsets_exact_fields_and_preserves_the_rest(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    preserved = {
        "heartbeat_at": FIXED_NOW - timedelta(seconds=4),
        "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=1),
        "last_attempt_at": FIXED_NOW + timedelta(seconds=5),
        "file_id": ObjectId(),
        "custom_metadata": {"nested": ["keep", 1]},
        "upload_owner_id": "upload-owner",
        "upload_lease_until": FIXED_NOW + timedelta(minutes=20),
        "upload_fencing_token": "upload-token",
    }
    removable = {
        "next_retry_at": FIXED_NOW - timedelta(seconds=1),
        "error_message": "old public error",
        "last_error": "old internal error",
    }
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=3,
        fields={**preserved, **removable},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})

    result = await ProcessingRepository(db).complete_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        3,
        "$literal-sensitive result",
        0,
    )

    after = await collection.find_one({"_id": fixture["document_id"]})
    removed = {
        "lease_until",
        "next_retry_at",
        "error_message",
        "last_error",
        "failed_at",
    }
    changed = {
        "status",
        "content",
        "page_count",
        "completed_at",
        "updated_at",
        "original_cleanup_status",
        "original_deleted_at",
    }
    assert result is True
    assert not (removed & after.keys())
    assert {
        key: value for key, value in after.items() if key not in removed | changed
    } == {
        key: value for key, value in before.items() if key not in removed | changed
    }
    assert after["worker_id"] == fixture["worker_id"]
    assert after["fencing_token"] == fixture["fencing_token"]
    assert _normalize_datetime(after["heartbeat_at"]) == _normalize_datetime(
        preserved["heartbeat_at"]
    )
    assert after["processing_cycle_id"] == fixture["processing_cycle_id"]
    assert after["attempt_count"] == 3
    assert _normalize_datetime(after["last_attempt_at"]) == _normalize_datetime(
        preserved["last_attempt_at"]
    )
    assert after["file_id"] == preserved["file_id"]
    assert after["custom_metadata"] == preserved["custom_metadata"]
    assert after["upload_owner_id"] == preserved["upload_owner_id"]
    assert _normalize_datetime(after["upload_lease_until"]) == _normalize_datetime(
        preserved["upload_lease_until"]
    )
    assert after["upload_fencing_token"] == preserved["upload_fencing_token"]
    assert after["original_cleanup_status"] == "pending"
    assert after["original_deleted_at"] is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_complete_processing_repeat_does_not_overwrite_confirmed_result(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)

    first = await repository.complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "resultado ganador",
        1,
    )
    before_repeat = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    second = await repository.complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "resultado repetido diferente",
        99,
    )
    after_repeat = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert first is True
    assert second is False
    assert before_repeat["original_cleanup_status"] == "pending"
    assert before_repeat["original_deleted_at"] is None
    assert after_repeat["original_cleanup_status"] == "pending"
    assert after_repeat["original_deleted_at"] is None
    assert after_repeat == before_repeat


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_completions_have_one_winner_and_do_not_overwrite(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def complete(content, page_count):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.complete_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            content,
            page_count,
        )

    results = await asyncio.gather(
        complete("resultado A", 1),
        complete("resultado B", 2),
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert sorted(results) == [False, True]
    expected_result = (
        ("resultado A", 1)
        if results[0] is True
        else ("resultado B", 2)
    )
    assert (
        persisted["content"],
        persisted["page_count"],
    ) == expected_result
    assert persisted["status"] == DocumentStatus.COMPLETED.value
    assert persisted["attempt_count"] == attempt_number


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recovery_fences_old_completion_and_allows_new_owner_after_attempt(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        worker_id="completion-old-owner",
        attempt_count=0,
    )
    repository = ProcessingRepository(db)
    old_attempt = await repository.record_ms2_attempt(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        cycle_id,
    )
    assert old_attempt == 1
    expired = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": now - timedelta(milliseconds=1)}},
    )
    assert expired.matched_count == 1

    recovered = await repository.recover_expired_processing("completion-new-owner")
    assert recovered is not None
    assert recovered.fencing_token != old_claim.fencing_token
    before_stale_completion = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    old_result = await repository.complete_processing(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        cycle_id,
        old_attempt,
        "resultado antiguo",
        1,
    )
    after_stale_completion = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    new_attempt = await repository.record_ms2_attempt(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
    )
    new_result = await repository.complete_processing(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
        new_attempt,
        "resultado propietario nuevo",
        1,
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert old_result is False
    assert after_stale_completion == before_stale_completion
    assert new_attempt == 2
    assert new_result is True
    assert persisted["content"] == "resultado propietario nuevo"
    assert persisted["attempt_count"] == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_heartbeat_racing_completion_cannot_mutate_completed_document(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def renew():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.renew_processing_lease(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
        )

    async def complete():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.complete_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            "resultado concurrente",
            1,
        )

    heartbeat_result, completion_result = await asyncio.gather(renew(), complete())
    persisted_after_race = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    heartbeat_after_completion = await repository.renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )
    persisted_after_late_heartbeat = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert heartbeat_result in (True, False)
    assert completion_result is True
    assert persisted_after_race["status"] == DocumentStatus.COMPLETED.value
    assert "lease_until" not in persisted_after_race
    assert heartbeat_after_completion is False
    assert persisted_after_late_heartbeat == persisted_after_race


_RED_FAILURE_MESSAGES = {
    "ms2_invalid_input": "El archivo PDF no es válido.",
    "pdf_too_large": "El archivo PDF supera el tamaño máximo permitido.",
    "pdf_unprocessable": "No se pudo procesar el archivo PDF.",
    "ms2_http_401": (
        "No se pudo completar el procesamiento debido a un problema técnico "
        "del servicio."
    ),
    "ms2_http_403": (
        "No se pudo completar el procesamiento debido a un problema técnico "
        "del servicio."
    ),
    "ms2_http_404": (
        "No se pudo completar el procesamiento debido a un problema técnico "
        "del servicio."
    ),
    "ms2_http_unclassified": (
        "No se pudo completar el procesamiento debido a un problema técnico "
        "del servicio."
    ),
}
_RED_EXHAUSTION_MESSAGES = {
    "attempts_exhausted": "Se agotaron los intentos de procesamiento.",
    "cycle_window_exhausted": "Se agotó el tiempo disponible para el procesamiento.",
}


async def _invoke_terminal_operation(repository, operation, fixture, **kwargs):
    method = getattr(repository, operation)
    arguments = (
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )
    if operation == "fail_processing":
        return await method(*arguments, **kwargs)
    return await method(*arguments)


@pytest.mark.parametrize(
    ("failure_code", "expected_message", "initial_attempt_count"),
    [
        ("ms2_invalid_input", "El archivo PDF no es válido.", 0),
        (
            "pdf_too_large",
            "El archivo PDF supera el tamaño máximo permitido.",
            4,
        ),
        (
            "pdf_unprocessable",
            "No se pudo procesar el archivo PDF.",
            0,
        ),
        (
            "ms2_http_401",
            "No se pudo completar el procesamiento debido a un problema técnico del servicio.",
            0,
        ),
        (
            "ms2_http_403",
            "No se pudo completar el procesamiento debido a un problema técnico del servicio.",
            0,
        ),
        (
            "ms2_http_404",
            "No se pudo completar el procesamiento debido a un problema técnico del servicio.",
            4,
        ),
        (
            "ms2_http_unclassified",
            "No se pudo completar el procesamiento debido a un problema técnico del servicio.",
            4,
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_processing_claim_authorized_attempt_and_preserve_original_pdf(
    testing_context,
    monkeypatch,
    failure_code,
    expected_message,
    initial_attempt_count,
):
    """Simulated classified failures persist terminal state; no HTTP is performed."""
    db, resources = testing_context
    document, claimed, now, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(
            db,
            resources,
            monkeypatch,
            attempt_count=initial_attempt_count,
        )
    )
    assert expected_message == _RED_FAILURE_MESSAGES[failure_code]

    failed = await ProcessingRepository(db).fail_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        failure_code,
    )

    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert failed is True
    assert persisted["status"] == DocumentStatus.FAILED.value
    assert persisted["last_error"] == failure_code
    assert persisted["error_message"] == expected_message
    assert persisted["attempt_count"] == attempt_number
    assert _normalize_datetime(persisted["last_attempt_at"]) == now
    assert _normalize_datetime(persisted["failed_at"]) == now
    assert persisted["worker_id"] == claimed.worker_id
    assert persisted["fencing_token"] == claimed.fencing_token
    assert persisted["processing_cycle_id"] == cycle_id
    assert persisted["file_id"] == document["file_id"]
    assert "lease_until" not in persisted
    assert "next_retry_at" not in persisted
    assert "completed_at" not in persisted
    assert "content" not in persisted
    assert "page_count" not in persisted
    gridfs = GridFSRepository(db)
    assert await gridfs.stat(document["file_id"]) is not None
    assert await gridfs.read(document["file_id"]) == document["pdf_bytes"]


@pytest.mark.parametrize(
    ("attempt_count", "last_attempt_at"),
    [(0, MISSING), (3, FIXED_NOW)],
    ids=["no-prior-attempt", "preserve-prior-attempt-history"],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_missing_original_preserves_attempt_history_and_file_reference(
    testing_context,
    monkeypatch,
    attempt_count,
    last_attempt_at,
):
    db, resources = testing_context
    now = _freeze_claim_clock(monkeypatch)
    fields = {}
    expected_last_attempt_at = None
    if last_attempt_at is not MISSING:
        fields["last_attempt_at"] = last_attempt_at
        expected_last_attempt_at = last_attempt_at
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
        fields=fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    file_id = before["file_id"]
    last_attempt_at_was_present = "last_attempt_at" in before
    last_attempt_at_before = before.get("last_attempt_at")

    failed = await ProcessingRepository(db).fail_missing_original(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        file_id=file_id,
        expected_attempt_count=attempt_count,
        expected_last_attempt_at=expected_last_attempt_at,
    )

    persisted = await collection.find_one({"_id": fixture["document_id"]})
    assert failed is True
    assert persisted["status"] == DocumentStatus.FAILED.value
    assert persisted["last_error"] == "pdf_original_missing"
    assert persisted["error_message"] == (
        "No se pudo completar el procesamiento debido a un problema técnico "
        "del servicio."
    )
    assert _normalize_datetime(persisted["failed_at"]) == now
    assert persisted["worker_id"] == fixture["worker_id"]
    assert persisted["fencing_token"] == fixture["fencing_token"]
    assert persisted["processing_cycle_id"] == fixture["processing_cycle_id"]
    assert persisted["file_id"] == file_id
    assert persisted["attempt_count"] == attempt_count
    assert ("last_attempt_at" in persisted) is last_attempt_at_was_present
    if not last_attempt_at_was_present:
        assert "last_attempt_at" not in persisted
    elif last_attempt_at_before is not None:
        assert _normalize_datetime(
            persisted["last_attempt_at"]
        ) == _normalize_datetime(last_attempt_at_before)
    else:
        assert persisted["last_attempt_at"] is None
    if last_attempt_at is not MISSING:
        assert _normalize_datetime(
            persisted["last_attempt_at"]
        ) == _normalize_datetime(last_attempt_at)
    assert "lease_until" not in persisted
    assert "next_retry_at" not in persisted
    assert "completed_at" not in persisted
    assert "content" not in persisted
    assert "page_count" not in persisted


@pytest.mark.parametrize(
    (
        "case",
        "document_changes",
        "argument_changes",
    ),
    [
        ("wrong-owner", {}, {"worker_id": "successor-worker"}),
        ("wrong-fencing", {}, {"fencing_token": "successor-fence"}),
        ("wrong-cycle", {}, {"processing_cycle_id": "successor-cycle"}),
        (
            "expired-lease",
            {"lease_until": FIXED_NOW - timedelta(milliseconds=1)},
            {},
        ),
        ("wrong-file-id", {}, {"file_id": ObjectId()}),
        ("changed-attempt-count", {"attempt_count": 3}, {}),
        (
            "changed-last-attempt",
            {"last_attempt_at": FIXED_NOW + timedelta(milliseconds=1)},
            {},
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_missing_original_rejects_stale_terminal_guards_unchanged(
    testing_context,
    monkeypatch,
    case,
    document_changes,
    argument_changes,
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=2,
        fields={"last_attempt_at": FIXED_NOW},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    if document_changes:
        update = await collection.update_one(
            {"_id": fixture["document_id"]},
            {"$set": document_changes},
        )
        assert update.matched_count == 1
    unchanged = await collection.find_one({"_id": fixture["document_id"]})
    arguments = {
        "worker_id": fixture["worker_id"],
        "fencing_token": fixture["fencing_token"],
        "processing_cycle_id": fixture["processing_cycle_id"],
        "file_id": before["file_id"],
        "expected_attempt_count": 2,
        "expected_last_attempt_at": FIXED_NOW,
    }
    arguments.update(argument_changes)

    failed = await ProcessingRepository(db).fail_missing_original(
        str(fixture["document_id"]),
        arguments.pop("worker_id"),
        arguments.pop("fencing_token"),
        arguments.pop("processing_cycle_id"),
        **arguments,
    )

    persisted = await collection.find_one({"_id": fixture["document_id"]})
    assert failed is False, case
    assert persisted == unchanged, case


@pytest.mark.parametrize(
    ("case", "field", "value", "unset"),
    [
        ("file-id-string", "file_id", "not-an-object-id", False),
        ("file-id-array", "file_id", [ObjectId()], False),
        ("attempt-count-bool", "attempt_count", True, False),
        ("attempt-count-string", "attempt_count", "2", False),
        ("last-attempt-string", "last_attempt_at", "not-a-date", False),
        ("last-attempt-bool", "last_attempt_at", False, False),
        ("last-attempt-null", "last_attempt_at", None, False),
        ("last-attempt-missing", "last_attempt_at", None, True),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_missing_original_rejects_incompatible_bson_guards_unchanged(
    testing_context,
    monkeypatch,
    case,
    field,
    value,
    unset,
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=2,
        fields={"last_attempt_at": FIXED_NOW},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    if unset:
        update = await collection.update_one(
            {"_id": fixture["document_id"]},
            {"$unset": {field: ""}},
        )
    else:
        update = await collection.update_one(
            {"_id": fixture["document_id"]},
            {"$set": {field: value}},
        )
    assert update.matched_count == 1
    unchanged = await collection.find_one({"_id": fixture["document_id"]})

    failed = await ProcessingRepository(db).fail_missing_original(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        file_id=before["file_id"],
        expected_attempt_count=2,
        expected_last_attempt_at=FIXED_NOW,
    )

    persisted = await collection.find_one({"_id": fixture["document_id"]})
    assert failed is False, case
    assert persisted == unchanged, case


async def _insert_completed_cleanup_candidate(
    db,
    resources,
    *,
    fields=None,
    unset_fields=(),
):
    """Crea un documento fixture completed con identidad de limpieza conocida."""
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        fields={
            "content": "",
            "page_count": 0,
            "completed_at": FIXED_NOW,
            "original_cleanup_status": "pending",
            "original_deleted_at": None,
            **(fields or {}),
        },
        unset_fields=unset_fields,
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]},
        {"file_id": 1},
    )
    status = (fields or {}).get("status", DocumentStatus.COMPLETED.value)
    result = await db[settings.mongo_collection].update_one(
        {"_id": fixture["document_id"]},
        {"$set": {"status": status}},
    )
    assert result.matched_count == 1
    return {**fixture, "file_id": persisted["file_id"]}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_validate_original_cleanup_candidate_accepts_exact_pending_identity(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(db, resources)

    result = await ProcessingRepository(db).validate_original_cleanup_candidate(
        str(fixture["document_id"]),
        fixture["processing_cycle_id"],
        FIXED_NOW,
        fixture["file_id"],
    )

    assert result is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_primitives_recover_gridfs_delete_before_confirm_without_reextracting(
    testing_context, monkeypatch
):
    """Prueba primitivas con recursos controlados; no autoriza una ruta operativa."""
    db, resources = testing_context
    document, claimed, now, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)
    content = "resultado persistido sin reextracción"
    completed = await repository.complete_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        content,
        2,
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert completed is True

    candidate = await repository.validate_original_cleanup_candidate(
        claimed.id,
        cycle_id,
        now,
        document["file_id"],
    )
    assert candidate is True

    from src.repository.gridfs_cleanup_repository import GridFSCleanupRepository

    cleanup_repository = GridFSCleanupRepository(
        db,
        gridfs_repository=GridFSRepository(db),
    )
    # Interrupción simulada: se elimina y verifica, pero aún no se confirma metadata.
    assert (
        await cleanup_repository.delete_and_verify_absent(document["file_id"])
        is True
    )
    after_first_delete = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert after_first_delete["status"] == DocumentStatus.COMPLETED.value
    assert after_first_delete["original_cleanup_status"] == "pending"
    assert after_first_delete["original_deleted_at"] is None
    assert after_first_delete == persisted
    assert await db["fs.files"].find_one({"_id": document["file_id"]}) is None
    assert (
        await db["fs.chunks"].find_one({"files_id": document["file_id"]})
        is None
    )
    # Validar de nuevo antes de repetir el borrado exacto tras la interrupción.
    assert (
        await repository.validate_original_cleanup_candidate(
            claimed.id,
            cycle_id,
            now,
            document["file_id"],
        )
        is True
    )
    # Recuperación idempotente: vuelve a comprobar ausencia antes de confirmar.
    assert (
        await cleanup_repository.delete_and_verify_absent(document["file_id"])
        is True
    )

    confirmed_at = now + timedelta(seconds=1, microseconds=456789)
    confirmation = await repository.confirm_original_cleanup(
        claimed.id,
        cycle_id,
        now,
        document["file_id"],
        confirmed_at,
    )
    after_first_confirmation = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    allowed_confirmation_fields = {
        "original_cleanup_status",
        "original_deleted_at",
        "updated_at",
    }
    assert {
        key: value
        for key, value in after_first_confirmation.items()
        if key not in allowed_confirmation_fields
    } == {
        key: value
        for key, value in persisted.items()
        if key not in allowed_confirmation_fields
    }
    repeated_confirmation = await repository.confirm_original_cleanup(
        claimed.id,
        cycle_id,
        now,
        document["file_id"],
        confirmed_at + timedelta(seconds=1),
    )
    after = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert confirmation is processing_repository.CleanupConfirmation.CONFIRMED
    assert (
        repeated_confirmation
        is processing_repository.CleanupConfirmation.ALREADY_CONFIRMED
    )
    assert after == after_first_confirmation
    assert after["status"] == DocumentStatus.COMPLETED.value
    assert after["content"] == persisted["content"] == content
    assert after["page_count"] == persisted["page_count"] == 2
    assert after["file_id"] == persisted["file_id"] == document["file_id"]
    assert after["original_cleanup_status"] == "completed"
    assert _normalize_datetime(after["original_deleted_at"]) == (
        confirmed_at.replace(
            microsecond=(confirmed_at.microsecond // 1000) * 1000
        )
    )


@pytest.mark.parametrize(
    ("case", "fields", "unset_fields", "identity_override"),
    [
        ("not-completed", {"status": DocumentStatus.PENDING.value}, (), {}),
        (
            "legacy-marker",
            {},
            ("original_cleanup_status",),
            {},
        ),
        (
            "wrong-cycle",
            {},
            (),
            {"processing_cycle_id": "stale-cycle"},
        ),
        (
            "wrong-completed-at",
            {},
            (),
            {"completed_at": FIXED_NOW + timedelta(milliseconds=1)},
        ),
        ("wrong-file-id", {}, (), {"file_id": ObjectId()}),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_validate_original_cleanup_candidate_rejects_stale_or_legacy_identity(
    testing_context,
    monkeypatch,
    case,
    fields,
    unset_fields,
    identity_override,
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(
        db,
        resources,
        fields=fields,
        unset_fields=unset_fields,
    )
    cycle_id = identity_override.get(
        "processing_cycle_id", fixture["processing_cycle_id"]
    )
    completed_at = identity_override.get("completed_at", FIXED_NOW)
    file_id = identity_override.get("file_id", fixture["file_id"])

    result = await ProcessingRepository(db).validate_original_cleanup_candidate(
        str(fixture["document_id"]),
        cycle_id,
        completed_at,
        file_id,
    )

    assert result is False, case


@pytest.mark.parametrize("reference_shape", ["scalar", "array"])
@pytest.mark.integration
@pytest.mark.asyncio
async def test_validate_original_cleanup_candidate_rejects_reference_in_any_state(
    testing_context, monkeypatch, reference_shape
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(db, resources)
    referenced_file_id = (
        fixture["file_id"]
        if reference_shape == "scalar"
        else [fixture["file_id"]]
    )
    await _insert_raw_pending(
        db,
        resources,
        fields={
            "status": DocumentStatus.FAILED.value,
            "file_id": referenced_file_id,
        },
    )

    result = await ProcessingRepository(db).validate_original_cleanup_candidate(
        str(fixture["document_id"]),
        fixture["processing_cycle_id"],
        FIXED_NOW,
        fixture["file_id"],
    )

    assert result is False


@pytest.mark.integration
@pytest.mark.asyncio
async def test_confirm_original_cleanup_concurrent_calls_preserve_first_timestamp(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(db, resources)
    repository = ProcessingRepository(db)
    confirmed_at_values = [
        FIXED_NOW + timedelta(seconds=1, microseconds=789456),
        FIXED_NOW + timedelta(seconds=2, microseconds=123987),
    ]
    barrier = asyncio.Barrier(2)

    async def confirm(confirmed_at):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        result = await repository.confirm_original_cleanup(
            str(fixture["document_id"]),
            fixture["processing_cycle_id"],
            FIXED_NOW,
            fixture["file_id"],
            confirmed_at,
        )
        return result, confirmed_at

    results = await asyncio.gather(
        *(confirm(confirmed_at) for confirmed_at in confirmed_at_values)
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    confirmation = processing_repository.CleanupConfirmation
    assert sorted(result.value for result, _ in results) == sorted(
        [
            confirmation.CONFIRMED.value,
            confirmation.ALREADY_CONFIRMED.value,
        ]
    )
    winning_timestamps = [
        confirmed_at
        for result, confirmed_at in results
        if result is confirmation.CONFIRMED
    ]
    assert len(winning_timestamps) == 1
    assert persisted["status"] == DocumentStatus.COMPLETED.value
    assert persisted["original_cleanup_status"] == "completed"
    assert _normalize_datetime(persisted["original_deleted_at"]) == (
        winning_timestamps[0].replace(
            microsecond=(winning_timestamps[0].microsecond // 1000) * 1000
        )
    )
    assert _normalize_datetime(persisted["updated_at"]) >= _normalize_datetime(
        persisted["original_deleted_at"]
    )
    assert persisted["file_id"] == fixture["file_id"]
    assert persisted["content"] == ""
    assert persisted["page_count"] == 0


@pytest.mark.parametrize(
    ("case", "fields", "supplied_cycle_id"),
    [
        ("stale-cycle", {}, "different-cycle"),
        ("invalid-marker", {"original_cleanup_status": "not-pending"}, None),
        ("boolean-page-count", {"page_count": True}, None),
        ("negative-page-count", {"page_count": -1}, None),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_cleanup_candidate_and_confirmation_reject_malformed_or_stale_document_unchanged(
    testing_context,
    monkeypatch,
    case,
    fields,
    supplied_cycle_id,
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(
        db,
        resources,
        fields=fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    cycle_id = supplied_cycle_id or fixture["processing_cycle_id"]
    repository = ProcessingRepository(db)

    candidate = await repository.validate_original_cleanup_candidate(
        str(fixture["document_id"]),
        cycle_id,
        FIXED_NOW,
        fixture["file_id"],
    )
    confirmation = await repository.confirm_original_cleanup(
        str(fixture["document_id"]),
        cycle_id,
        FIXED_NOW,
        fixture["file_id"],
        FIXED_NOW + timedelta(seconds=1),
    )
    after = await collection.find_one({"_id": fixture["document_id"]})

    assert candidate is False, case
    assert confirmation is processing_repository.CleanupConfirmation.STALE, case
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_confirm_original_cleanup_keeps_future_updated_at_monotonic(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_completed_cleanup_candidate(db, resources)
    future_updated_at = FIXED_NOW + timedelta(days=3, microseconds=789000)
    await db[settings.mongo_collection].update_one(
        {"_id": fixture["document_id"]},
        {"$set": {"updated_at": future_updated_at}},
    )

    result = await ProcessingRepository(db).confirm_original_cleanup(
        str(fixture["document_id"]),
        fixture["processing_cycle_id"],
        FIXED_NOW,
        fixture["file_id"],
        FIXED_NOW + timedelta(seconds=1),
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    assert result is processing_repository.CleanupConfirmation.CONFIRMED
    assert _normalize_datetime(persisted["updated_at"]) == future_updated_at


@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_processing_allows_concluded_attempt_after_window_with_live_lease(
    testing_context, monkeypatch
):
    db, resources = testing_context
    failure_now = FIXED_NOW + timedelta(minutes=11)
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(
            db,
            resources,
            monkeypatch,
            attempt_count=0,
        )
    )
    await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": failure_now + timedelta(seconds=1)}},
    )

    class FailureDateTime:
        @classmethod
        def now(cls, tz=None):
            assert tz is timezone.utc
            return failure_now

    monkeypatch.setattr(processing_repository, "datetime", FailureDateTime)
    result = await ProcessingRepository(db).fail_processing(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
        cycle_id,
        attempt_number,
        "ms2_invalid_input",
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert result is True
    assert persisted["attempt_count"] == attempt_number == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_processing_rejects_previous_attempt_without_mutation(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=2,
        fields={"last_attempt_at": FIXED_NOW},
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    result = await ProcessingRepository(db).fail_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "pdf_unprocessable",
    )
    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is False
    assert after == before


@pytest.mark.parametrize(
    ("case", "attempt_count", "last_attempt_at", "cycle_started_at", "expected"),
    [
        ("five-attempts", 5, FIXED_NOW, FIXED_NOW - timedelta(minutes=1), True),
        ("four-attempts-live-window", 4, FIXED_NOW, FIXED_NOW - timedelta(minutes=1), False),
        ("missing-counter-expired-window", MISSING, MISSING, FIXED_NOW - timedelta(minutes=10), True),
        ("zero-counter-expired-window", 0, None, FIXED_NOW - timedelta(minutes=10), True),
        ("one-attempt-expired-window", 1, FIXED_NOW, FIXED_NOW - timedelta(minutes=10), True),
        ("four-attempts-expired-window", 4, FIXED_NOW, FIXED_NOW - timedelta(minutes=10), True),
        (
            "one-millisecond-before-window",
            4,
            FIXED_NOW,
            FIXED_NOW - timedelta(minutes=10) + timedelta(milliseconds=1),
            False,
        ),
        (
            "one-millisecond-after-window",
            4,
            FIXED_NOW,
            FIXED_NOW - timedelta(minutes=10) - timedelta(milliseconds=1),
            True,
        ),
        ("both-budgets-exhausted", 5, FIXED_NOW, FIXED_NOW - timedelta(minutes=10), True),
        ("bson-int64-exhausted", Int64(5), FIXED_NOW, FIXED_NOW - timedelta(minutes=1), True),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_exhausted_processing_enforces_attempt_and_window_budgets(
    testing_context,
    monkeypatch,
    case,
    attempt_count,
    last_attempt_at,
    cycle_started_at,
    expected,
):
    """Caller must establish no authorized request is awaiting an acceptable result."""
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fields = {"processing_cycle_started_at": cycle_started_at}
    unset_fields = []
    if last_attempt_at is MISSING:
        unset_fields.append("last_attempt_at")
    else:
        fields["last_attempt_at"] = last_attempt_at
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
        fields=fields,
        unset_fields=tuple(unset_fields),
    )
    before = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )

    result = await ProcessingRepository(db).fail_exhausted_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )

    after = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is expected, case
    if expected:
        if attempt_count is MISSING:
            assert "attempt_count" not in after
        else:
            assert after["attempt_count"] == before["attempt_count"]
        expected_code = (
            "attempts_exhausted"
            if attempt_count == 5
            else "cycle_window_exhausted"
        )
        assert after["last_error"] == expected_code
        assert after["error_message"] == _RED_EXHAUSTION_MESSAGES[expected_code]
    else:
        assert after == before


@pytest.mark.parametrize(
    ("case", "attempt_count", "fields", "unset_fields"),
    [
        ("missing-counter-with-date", MISSING, {"last_attempt_at": FIXED_NOW}, ("attempt_count",)),
        ("zero-counter-with-date", 0, {"last_attempt_at": FIXED_NOW}, ()),
        ("positive-counter-missing-date", 1, {}, ("last_attempt_at",)),
        ("negative-counter", -1, {"last_attempt_at": FIXED_NOW}, ()),
        ("counter-over-five", 6, {"last_attempt_at": FIXED_NOW}, ()),
        ("null-counter", None, {}, ()),
        ("boolean-counter", True, {"last_attempt_at": FIXED_NOW}, ()),
        ("double-counter", 1.0, {"last_attempt_at": FIXED_NOW}, ()),
        ("decimal-counter", Decimal128("1"), {"last_attempt_at": FIXED_NOW}, ()),
        ("string-counter", "1", {"last_attempt_at": FIXED_NOW}, ()),
        ("array-counter", [1], {"last_attempt_at": FIXED_NOW}, ()),
        ("positive-counter-array-date", 1, {"last_attempt_at": [FIXED_NOW]}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_exhausted_processing_rejects_inconsistent_attempt_state_unchanged(
    testing_context, monkeypatch, case, attempt_count, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=attempt_count,
        fields={
            "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=11),
            **fields,
        },
        unset_fields=unset_fields,
    )
    before = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    result = await ProcessingRepository(db).fail_exhausted_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
    )
    after = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert result is False, case
    assert after == before


@pytest.mark.parametrize(
    ("operation", "fields", "unset_fields"),
    [
        ("fail_processing", {"status": "pending"}, ()),
        ("fail_processing", {"status": "completed"}, ()),
        ("fail_processing", {"status": "failed"}, ()),
        ("fail_processing", {"worker_id": "other-worker"}, ()),
        ("fail_processing", {"fencing_token": "old-token"}, ()),
        ("fail_processing", {"processing_cycle_id": "old-cycle"}, ()),
        ("fail_processing", {"lease_until": FIXED_NOW - timedelta(milliseconds=1)}, ()),
        ("fail_processing", {"lease_until": [FIXED_NOW]}, ()),
        ("fail_processing", {"updated_at": "not-a-date"}, ()),
        ("fail_processing", {"completed_at": FIXED_NOW}, ()),
        ("fail_processing", {"status": ["processing"]}, ()),
        ("fail_processing", {"worker_id": ["attempt-worker"]}, ()),
        ("fail_processing", {"fencing_token": ["attempt-fencing-token"]}, ()),
        ("fail_processing", {"processing_cycle_id": ["attempt-cycle-id"]}, ()),
        ("fail_processing", {"processing_cycle_started_at": FIXED_NOW + timedelta(milliseconds=1)}, ()),
        ("fail_processing", {"lease_until": None}, ()),
        ("fail_processing", {"lease_until": "not-a-date"}, ()),
        ("fail_processing", {"updated_at": [FIXED_NOW]}, ()),
        ("fail_processing", {"failed_at": [FIXED_NOW]}, ()),
        ("fail_processing", {"completed_at": [FIXED_NOW]}, ()),
        ("fail_processing", {"next_retry_at": "not-a-date"}, ()),
        ("fail_processing", {"next_retry_at": [FIXED_NOW]}, ()),
        ("fail_exhausted_processing", {"status": "pending"}, ()),
        ("fail_exhausted_processing", {"status": "completed"}, ()),
        ("fail_exhausted_processing", {"status": "failed"}, ()),
        ("fail_exhausted_processing", {"worker_id": "other-worker"}, ()),
        ("fail_exhausted_processing", {"fencing_token": "old-token"}, ()),
        ("fail_exhausted_processing", {"processing_cycle_id": "old-cycle"}, ()),
        ("fail_exhausted_processing", {"lease_until": FIXED_NOW - timedelta(milliseconds=1)}, ()),
        ("fail_exhausted_processing", {"lease_until": [FIXED_NOW]}, ()),
        ("fail_exhausted_processing", {"updated_at": "not-a-date"}, ()),
        ("fail_exhausted_processing", {"failed_at": FIXED_NOW}, ()),
        ("fail_exhausted_processing", {"status": ["processing"]}, ()),
        ("fail_exhausted_processing", {"worker_id": ["attempt-worker"]}, ()),
        ("fail_exhausted_processing", {"fencing_token": ["attempt-fencing-token"]}, ()),
        ("fail_exhausted_processing", {"processing_cycle_id": ["attempt-cycle-id"]}, ()),
        ("fail_exhausted_processing", {"processing_cycle_started_at": FIXED_NOW + timedelta(milliseconds=1)}, ()),
        ("fail_exhausted_processing", {"lease_until": None}, ()),
        ("fail_exhausted_processing", {"lease_until": "not-a-date"}, ()),
        ("fail_exhausted_processing", {"updated_at": [FIXED_NOW]}, ()),
        ("fail_exhausted_processing", {"completed_at": [FIXED_NOW]}, ()),
        ("fail_exhausted_processing", {"failed_at": [FIXED_NOW]}, ()),
        ("fail_exhausted_processing", {"next_retry_at": "not-a-date"}, ()),
        ("fail_exhausted_processing", {"next_retry_at": [FIXED_NOW]}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_terminal_failure_rejects_invalid_property_or_state_without_mutation(
    testing_context, monkeypatch, operation, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    base = {
        "last_attempt_at": FIXED_NOW,
        "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=11),
    }
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=5,
        fields={**base, **fields},
        unset_fields=unset_fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    kwargs = {"attempt_number": 5, "failure_code": "pdf_unprocessable"}
    result = await _invoke_terminal_operation(
        ProcessingRepository(db), operation, fixture, **kwargs
    )
    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is False, operation
    assert after == before


@pytest.mark.parametrize(
    "operation",
    ["fail_processing", "fail_exhausted_processing"],
)
@pytest.mark.parametrize(
    "updated_at",
    [MISSING, None],
    ids=["updated-at-missing", "updated-at-null"],
)
@pytest.mark.parametrize(
    "terminal_marks",
    ["missing", "null"],
    ids=["terminal-marks-missing", "terminal-marks-null"],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_terminal_failure_accepts_inclusive_lease_and_missing_or_null_dates(
    testing_context,
    monkeypatch,
    operation,
    updated_at,
    terminal_marks,
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fields = {
        "last_attempt_at": FIXED_NOW,
        "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=10),
        "lease_until": FIXED_NOW,
        "next_retry_at": None,
    }
    unset_fields = []
    if updated_at is MISSING:
        unset_fields.append("updated_at")
    else:
        fields["updated_at"] = updated_at
    if terminal_marks == "null":
        fields.update({"completed_at": None, "failed_at": None})
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=5,
        fields=fields,
        unset_fields=tuple(unset_fields),
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    assert _normalize_datetime(before["lease_until"]) == FIXED_NOW
    if terminal_marks == "missing":
        assert "completed_at" not in before
        assert "failed_at" not in before
    else:
        assert before["completed_at"] is None
        assert before["failed_at"] is None
    if updated_at is MISSING:
        assert "updated_at" not in before
    else:
        assert before["updated_at"] is None

    result = await _invoke_terminal_operation(
        ProcessingRepository(db),
        operation,
        fixture,
        attempt_number=5,
        failure_code="pdf_unprocessable",
    )
    persisted = await collection.find_one({"_id": fixture["document_id"]})
    assert result is True
    assert persisted["status"] == DocumentStatus.FAILED.value
    assert _normalize_datetime(persisted["updated_at"]) == FIXED_NOW


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_permanent_failures_have_one_winner_and_exact_persisted_reason(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=1,
        fields={"last_attempt_at": FIXED_NOW},
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def fail(code):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.fail_processing(
            str(fixture["document_id"]),
            fixture["worker_id"],
            fixture["fencing_token"],
            fixture["processing_cycle_id"],
            1,
            code,
        )

    results = await asyncio.gather(
        fail("ms2_invalid_input"),
        fail("pdf_unprocessable"),
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert sorted(results) == [False, True]
    winning_code = "ms2_invalid_input" if results[0] else "pdf_unprocessable"
    assert persisted["last_error"] == winning_code
    assert persisted["error_message"] == _RED_FAILURE_MESSAGES[winning_code]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_concurrent_exhaustion_has_one_winner_and_does_not_reset_attempts(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_attempt_document(
        db,
        resources,
        attempt_count=5,
        fields={
            "last_attempt_at": FIXED_NOW,
            "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=1),
        },
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def exhaust():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.fail_exhausted_processing(
            str(fixture["document_id"]),
            fixture["worker_id"],
            fixture["fencing_token"],
            fixture["processing_cycle_id"],
        )

    results = await asyncio.gather(exhaust(), exhaust())
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert sorted(results) == [False, True]
    assert persisted["attempt_count"] == 5
    assert persisted["last_error"] == "attempts_exhausted"
    assert persisted["error_message"] == _RED_EXHAUSTION_MESSAGES["attempts_exhausted"]


@pytest.mark.parametrize(
    ("operation", "attempt_count", "fields"),
    [
        ("fail_processing", 1, {"last_attempt_at": FIXED_NOW}),
        (
            "fail_exhausted_processing",
            5,
            {
                "last_attempt_at": FIXED_NOW,
                "processing_cycle_started_at": FIXED_NOW - timedelta(minutes=1),
            },
        ),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_terminal_failure_rejects_missing_document_without_mutation(
    testing_context, monkeypatch, operation, attempt_count, fields
):
    db, _ = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = {
        "document_id": ObjectId(),
        "worker_id": "attempt-worker",
        "fencing_token": "attempt-fencing-token",
        "processing_cycle_id": "attempt-cycle-id",
    }
    result = await _invoke_terminal_operation(
        ProcessingRepository(db),
        operation,
        fixture,
        attempt_number=attempt_count,
        failure_code="pdf_unprocessable",
    )
    assert result is False
    assert await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    ) is None


@pytest.mark.parametrize(
    ("fields", "unset_fields"),
    [
        ({}, ("last_attempt_at",)),
        ({"last_attempt_at": None}, ()),
        ({"last_attempt_at": "not-a-date"}, ()),
        ({"last_attempt_at": [FIXED_NOW]}, ()),
    ],
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_fail_processing_rejects_invalid_last_attempt_timestamp_unchanged(
    testing_context, monkeypatch, fields, unset_fields
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=1,
        fields=fields,
        unset_fields=unset_fields,
    )
    collection = db[settings.mongo_collection]
    before = await collection.find_one({"_id": fixture["document_id"]})
    result = await ProcessingRepository(db).fail_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "pdf_unprocessable",
    )
    after = await collection.find_one({"_id": fixture["document_id"]})
    assert result is False
    assert after == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recovery_fences_old_terminal_failure_and_allows_new_owner(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, old_claim, now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        worker_id="terminal-old-owner",
        attempt_count=0,
    )
    repository = ProcessingRepository(db)
    old_attempt = await repository.record_ms2_attempt(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        cycle_id,
    )
    assert old_attempt == 1
    await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": now - timedelta(milliseconds=1)}},
    )
    recovered = await repository.recover_expired_processing("terminal-new-owner")
    assert recovered is not None
    before_stale = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    stale = await repository.fail_processing(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        cycle_id,
        old_attempt,
        "pdf_unprocessable",
    )
    after_stale = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    current_attempt = await repository.record_ms2_attempt(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
    )
    current = await repository.fail_processing(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
        current_attempt,
        "pdf_unprocessable",
    )
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert stale is False
    assert after_stale == before_stale
    assert current_attempt == 2
    assert current is True
    assert persisted["status"] == DocumentStatus.FAILED.value
    assert persisted["attempt_count"] == 2
    assert persisted["worker_id"] == recovered.worker_id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_permanent_failure_racing_completion_has_one_consistent_winner(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def fail():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.fail_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            "ms2_invalid_input",
        )

    async def complete():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.complete_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            "resultado aceptable",
            1,
        )

    failed, completed = await asyncio.gather(fail(), complete())
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert sorted((failed, completed)) == [False, True]
    if failed:
        assert persisted["status"] == DocumentStatus.FAILED.value
        assert persisted["last_error"] == "ms2_invalid_input"
        assert persisted["error_message"] == _RED_FAILURE_MESSAGES["ms2_invalid_input"]
        assert "content" not in persisted
    else:
        assert persisted["status"] == DocumentStatus.COMPLETED.value
        assert persisted["content"] == "resultado aceptable"
        assert persisted["page_count"] == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_exhaustion_racing_completion_is_atomic_not_an_orchestration_policy(
    testing_context, monkeypatch
):
    """This checks MongoDB exclusion only; orchestration must prevent premature exhaustion."""
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(
            db,
            resources,
            monkeypatch,
            attempt_count=4,
        )
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def exhaust():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.fail_exhausted_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
        )

    async def complete():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.complete_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            "quinto resultado aceptable",
            1,
        )

    exhausted, completed = await asyncio.gather(exhaust(), complete())
    persisted = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert sorted((exhausted, completed)) == [False, True]
    if exhausted:
        assert persisted["status"] == DocumentStatus.FAILED.value
        assert persisted["last_error"] == "attempts_exhausted"
    else:
        assert persisted["status"] == DocumentStatus.COMPLETED.value
        assert persisted["content"] == "quinto resultado aceptable"
        assert persisted["attempt_count"] == 5


@pytest.mark.integration
@pytest.mark.asyncio
async def test_heartbeat_racing_failure_cannot_mutate_failed_document(
    testing_context, monkeypatch
):
    db, resources = testing_context
    document, claimed, _, cycle_id, attempt_number = (
        await _claim_and_record_processing_attempt(db, resources, monkeypatch)
    )
    repository = ProcessingRepository(db)
    barrier = asyncio.Barrier(2)

    async def renew():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.renew_processing_lease(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
        )

    async def fail():
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await repository.fail_processing(
            claimed.id,
            claimed.worker_id,
            claimed.fencing_token,
            cycle_id,
            attempt_number,
            "pdf_unprocessable",
        )

    heartbeat, failed = await asyncio.gather(renew(), fail())
    after_race = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    late_heartbeat = await repository.renew_processing_lease(
        claimed.id,
        claimed.worker_id,
        claimed.fencing_token,
    )
    after_late_heartbeat = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert heartbeat in (True, False)
    assert failed is True
    assert after_race["status"] == DocumentStatus.FAILED.value
    assert "lease_until" not in after_race
    assert late_heartbeat is False
    assert after_late_heartbeat == after_race


@pytest.mark.integration
@pytest.mark.asyncio
async def test_repeated_terminal_failure_does_not_overwrite_first_reason(
    testing_context, monkeypatch
):
    db, resources = testing_context
    _freeze_claim_clock(monkeypatch)
    fixture = await _insert_processing_completion_document(
        db,
        resources,
        attempt_count=1,
        fields={"last_attempt_at": FIXED_NOW},
    )
    repository = ProcessingRepository(db)
    first = await repository.fail_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "ms2_invalid_input",
    )
    before_repeat = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    repeated = await repository.fail_processing(
        str(fixture["document_id"]),
        fixture["worker_id"],
        fixture["fencing_token"],
        fixture["processing_cycle_id"],
        1,
        "pdf_unprocessable",
    )
    after_repeat = await db[settings.mongo_collection].find_one(
        {"_id": fixture["document_id"]}
    )
    assert first is True
    assert repeated is False
    assert after_repeat == before_repeat


@pytest.mark.integration
@pytest.mark.asyncio
async def test_recovered_exhausted_budget_fails_under_new_fencing_and_preserves_pdf(
    testing_context, monkeypatch
):
    """Recovery preserves the exhausted budget; orchestration owns remote-call liveness."""
    db, resources = testing_context
    document, old_claim, now, cycle_id = await _claim_processing_document(
        db,
        resources,
        monkeypatch,
        worker_id="exhausted-old-owner",
        attempt_count=4,
    )
    repository = ProcessingRepository(db)
    fifth_attempt = await repository.record_ms2_attempt(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        old_claim.processing_cycle_id,
    )
    assert fifth_attempt == 5
    after_fifth_attempt = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    original_cycle_started_at = after_fifth_attempt["processing_cycle_started_at"]
    original_last_attempt_at = after_fifth_attempt["last_attempt_at"]
    custom_fields = {
        "content": "old extracted result",
        "page_count": 7,
        "next_retry_at": now - timedelta(seconds=1),
        "error_message": "old public error",
        "last_error": "old_internal_error",
        "custom_metadata": {"nested": {"preserve": True}},
        "upload_owner_id": "preserved-upload-owner",
        "upload_fencing_token": "preserved-upload-fencing",
        "upload_lease_until": now + timedelta(minutes=30),
        "updated_at": now + timedelta(minutes=3),
    }
    update_fields = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": custom_fields},
    )
    assert update_fields.matched_count == 1
    expired = await db[settings.mongo_collection].update_one(
        {"_id": document["document_id"]},
        {"$set": {"lease_until": now - timedelta(milliseconds=1)}},
    )
    assert expired.matched_count == 1

    recovered = await repository.recover_expired_processing("exhausted-new-owner")
    assert recovered is not None
    assert recovered.worker_id != old_claim.worker_id
    assert recovered.fencing_token != old_claim.fencing_token
    assert recovered.processing_cycle_id == cycle_id
    recovered_before_terminalization = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert recovered_before_terminalization["worker_id"] == recovered.worker_id
    assert recovered_before_terminalization["fencing_token"] == recovered.fencing_token
    assert recovered_before_terminalization["processing_cycle_id"] == cycle_id
    assert (
        recovered_before_terminalization["processing_cycle_started_at"]
        == original_cycle_started_at
    )
    assert recovered_before_terminalization["attempt_count"] == 5
    assert (
        recovered_before_terminalization["last_attempt_at"]
        == original_last_attempt_at
    )

    stale_result = await repository.fail_exhausted_processing(
        old_claim.id,
        old_claim.worker_id,
        old_claim.fencing_token,
        old_claim.processing_cycle_id,
    )
    after_stale_owner = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert stale_result is False
    assert after_stale_owner == recovered_before_terminalization

    sixth_attempt = await repository.record_ms2_attempt(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
    )
    after_sixth_attempt_rejection = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )
    assert sixth_attempt is None
    assert after_sixth_attempt_rejection == recovered_before_terminalization

    terminalized = await repository.fail_exhausted_processing(
        recovered.id,
        recovered.worker_id,
        recovered.fencing_token,
        recovered.processing_cycle_id,
    )
    after_terminalization = await db[settings.mongo_collection].find_one(
        {"_id": document["document_id"]}
    )

    assert terminalized is True
    assert after_terminalization["status"] == DocumentStatus.FAILED.value
    assert after_terminalization["attempt_count"] == 5
    assert after_terminalization["last_attempt_at"] == original_last_attempt_at
    assert after_terminalization["last_error"] == "attempts_exhausted"
    assert (
        after_terminalization["error_message"]
        == "Se agotaron los intentos de procesamiento."
    )
    assert _normalize_datetime(after_terminalization["failed_at"]) == now
    assert _normalize_datetime(after_terminalization["updated_at"]) == custom_fields[
        "updated_at"
    ]
    assert "lease_until" not in after_terminalization
    assert "next_retry_at" not in after_terminalization
    assert "completed_at" not in after_terminalization
    assert "content" not in after_terminalization
    assert "page_count" not in after_terminalization
    assert after_terminalization["worker_id"] == recovered.worker_id
    assert after_terminalization["fencing_token"] == recovered.fencing_token
    assert after_terminalization["processing_cycle_id"] == cycle_id
    assert (
        after_terminalization["processing_cycle_started_at"]
        == original_cycle_started_at
    )
    assert after_terminalization["file_id"] == document["file_id"]
    assert after_terminalization["custom_metadata"] == custom_fields["custom_metadata"]
    assert after_terminalization["upload_owner_id"] == custom_fields["upload_owner_id"]
    assert (
        after_terminalization["upload_fencing_token"]
        == custom_fields["upload_fencing_token"]
    )
    assert (
        _normalize_datetime(after_terminalization["upload_lease_until"])
        == _normalize_datetime(custom_fields["upload_lease_until"])
    )

    removed_fields = {
        "lease_until",
        "next_retry_at",
        "completed_at",
        "content",
        "page_count",
    }
    changed_fields = {
        "status",
        "failed_at",
        "updated_at",
        "error_message",
        "last_error",
    }
    assert {
        key: value
        for key, value in after_terminalization.items()
        if key not in removed_fields | changed_fields
    } == {
        key: value
        for key, value in recovered_before_terminalization.items()
        if key not in removed_fields | changed_fields
    }

    gridfs = GridFSRepository(db)
    assert await gridfs.stat(document["file_id"]) is not None
    assert await gridfs.read(document["file_id"]) == document["pdf_bytes"]
