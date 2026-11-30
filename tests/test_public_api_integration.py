"""Real MongoDB/GridFS integration tests for the public document API."""

import asyncio
import hashlib
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pymupdf
import pytest
from bson import ObjectId
from httpx import ASGITransport, AsyncClient

from src.api.docs_api import get_document_service
from src.api.pdf_validation import PdfValidationExecutor
from src.config.config import settings
from src.database.mongodb import MongoDB
from src.main import app
from src.repository.document_repository import DocumentRepository
from src.repository.gridfs_repository import GridFSRepository
from src.services.document_service import DocumentService


PUBLIC_FIELDS = {
    "id",
    "filename",
    "checksum",
    "size_bytes",
    "status",
    "content",
    "page_count",
    "error_message",
    "created_at",
    "updated_at",
}
INTERNAL_FIELDS = {
    "file_id",
    "upload_owner_id",
    "upload_lease_until",
    "upload_fencing_token",
    "worker_id",
    "lease_until",
    "heartbeat_at",
    "fencing_token",
    "processing_cycle_id",
    "attempt_count",
    "next_retry_at",
    "last_error",
    "processing_cycle_started_at",
    "last_attempt_at",
    "failed_at",
    "completed_at",
    "original_cleanup_status",
    "original_deleted_at",
}
TECHNICAL_PUBLIC_ERROR = (
    "No se pudo completar el procesamiento debido a un problema técnico del servicio."
)
GENERIC_PUBLIC_ERROR = "No se pudo procesar el documento PDF."


def _make_pdf(token: str) -> bytes:
    pdf = pymupdf.open()
    page = pdf.new_page()
    page.insert_text((72, 72), f"public API integration {token}")
    content = pdf.tobytes()
    pdf.close()
    return content


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.replace(microsecond=(value.microsecond // 1000) * 1000)


@asynccontextmanager
async def _real_api_environment():
    """Use only the configured testing DB and clean up only test-owned IDs."""
    testing_db = MongoDB.for_testing()
    document_ids: set[ObjectId] = set()
    file_ids: set[ObjectId] = set()
    checksums: set[str] = set()
    executor = PdfValidationExecutor()
    previous_executor = getattr(app.state, "pdf_validation_executor", None)
    previous_marker = object()
    previous_override = app.dependency_overrides.get(
        get_document_service, previous_marker
    )
    repository = None
    original_error = None

    async def finish():
        errors = []

        async def attempt(operation):
            try:
                await operation()
            except BaseException as error:
                errors.append(error)

        async def discover_owned_records():
            if testing_db.db is None:
                return
            collection = testing_db.db[settings.mongo_collection]
            for checksum in checksums:
                docs = await collection.find(
                    {"checksum": checksum}
                ).to_list(length=None)
                for doc in docs:
                    document_ids.add(doc["_id"])
                    if isinstance(doc.get("file_id"), ObjectId):
                        file_ids.add(doc["file_id"])
                files = await testing_db.db["fs.files"].find(
                    {"metadata.checksum": checksum}, {"_id": 1}
                ).to_list(length=None)
                file_ids.update(file["_id"] for file in files)

        await attempt(discover_owned_records)
        if testing_db.db is not None:
            collection = testing_db.db[settings.mongo_collection]
            for file_id in tuple(file_ids):
                await attempt(
                    lambda file_id=file_id: testing_db.db["fs.files"].delete_one(
                        {"_id": file_id}
                    )
                )
                await attempt(
                    lambda file_id=file_id: testing_db.db["fs.chunks"].delete_many(
                        {"files_id": file_id}
                    )
                )
            for document_id in tuple(document_ids):
                await attempt(
                    lambda document_id=document_id: collection.delete_one(
                        {"_id": document_id}
                    )
                )

        await attempt(testing_db.disconnect)

        def restore_override():
            if previous_override is previous_marker:
                app.dependency_overrides.pop(get_document_service, None)
            else:
                app.dependency_overrides[get_document_service] = previous_override

        def restore_executor_state():
            app.state.pdf_validation_executor = previous_executor

        for operation in (restore_override, restore_executor_state):
            try:
                operation()
            except BaseException as error:
                errors.append(error)
        await attempt(lambda: asyncio.to_thread(
            executor.shutdown, wait=True, cancel_futures=True
        ))

        if original_error is not None:
            for error in errors:
                original_error.add_note(
                    f"La limpieza/restauración también falló: {error!r}"
                )
        elif errors:
            first_error, *other_errors = errors
            for error in other_errors:
                first_error.add_note(
                    f"Otra operación de limpieza/restauración falló: {error!r}"
                )
            raise first_error

    try:
        app.state.pdf_validation_executor = executor
        await testing_db.connect()
        repository = DocumentRepository(testing_db.db)
        service = DocumentService(repository=repository)
        app.dependency_overrides[get_document_service] = lambda: service
        yield testing_db, repository, service, document_ids, file_ids, checksums
    except BaseException as error:
        original_error = error
        await finish()
        raise
    else:
        await finish()


async def _seed_document(
    db,
    repository,
    document_ids,
    file_ids,
    checksums,
    *,
    token,
    status,
    with_original=False,
    error_message=None,
):
    document_id = ObjectId()
    document_ids.add(document_id)
    stored_bytes = f"test-owned GridFS bytes for {token}".encode()
    checksum = hashlib.sha256(stored_bytes).hexdigest()
    checksums.add(checksum)
    filename = f"{status}-{token}.pdf"
    file_id = None
    if with_original:
        file_id = ObjectId()
        file_ids.add(file_id)
        await GridFSRepository(db).save(
            file_id,
            filename,
            stored_bytes,
            metadata={
                "document_id": str(document_id),
                "checksum": checksum,
                "test_token": token,
            },
        )

    now = datetime.now(timezone.utc).replace(microsecond=0)
    future = now + timedelta(hours=1)
    document = {
        "_id": document_id,
        "filename": filename,
        "checksum": checksum,
        "size_bytes": len(stored_bytes),
        "status": status,
        "content": f"historical or persisted text {token}",
        "page_count": 7,
        "error_message": error_message or f"stale error {token}",
        "created_at": now,
        "updated_at": now + timedelta(seconds=1),
        "file_id": file_id,
        "upload_owner_id": f"upload-owner-{token}",
        "upload_lease_until": future,
        "upload_fencing_token": f"upload-fence-{token}",
        "worker_id": f"worker-{token}",
        "lease_until": future,
        "heartbeat_at": now,
        "fencing_token": f"worker-fence-{token}",
        "processing_cycle_id": f"cycle-{token}",
        "processing_cycle_started_at": now,
        "attempt_count": 2,
        "last_attempt_at": now,
        "last_error": f"private traceback {token}",
        "next_retry_at": future,
        "completed_at": now,
        "failed_at": now,
        "original_cleanup_status": None,
        "original_deleted_at": None,
    }
    if status == "uploading":
        # A live reservation without a GridFS reference is a valid uploading state.
        document["file_id"] = None
    if status == "completed":
        # Model an already-confirmed cleanup; the historical file_id is retained.
        document["original_cleanup_status"] = "completed"
        document["original_deleted_at"] = now
        document["file_id"] = ObjectId()
    await repository.collection.insert_one(document)
    return document, stored_bytes


def _assert_public_body(body, document, *, expected_error=None):
    assert set(body) == PUBLIC_FIELDS
    assert INTERNAL_FIELDS.isdisjoint(body)
    assert body["id"] == str(document["_id"])
    assert body["status"] == document["status"]
    assert body["created_at"] == _utc(document["created_at"]).isoformat().replace(
        "+00:00", "Z"
    )
    assert body["updated_at"] == _utc(document["updated_at"]).isoformat().replace(
        "+00:00", "Z"
    )
    assert body["error_message"] == expected_error
    if document["status"] == "completed":
        assert body["content"] == document["content"]
        assert body["page_count"] == document["page_count"]
    else:
        assert body["content"] is None
        assert body["page_count"] is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_get_states_listing_and_public_mutations_are_read_only():
    async with _real_api_environment() as (
        db,
        repository,
        _service,
        document_ids,
        file_ids,
        checksums,
    ):
        token = uuid.uuid4().hex
        documents = {}
        gridfs_payloads = {}
        specifications = [
            ("uploading", False, None),
            ("pending", True, None),
            ("processing", True, None),
            ("completed", False, None),
            ("failed", True, TECHNICAL_PUBLIC_ERROR),
            ("failed-internal", True, "private driver exception from MS2"),
            ("legacy-paused", False, "legacy unclassified error"),
        ]
        for status, with_original, error in specifications:
            public_status = "failed" if status == "failed-internal" else status
            document, stored_bytes = await _seed_document(
                db.db,
                repository,
                document_ids,
                file_ids,
                checksums,
                token=f"{token}-{status}",
                status=public_status,
                with_original=with_original,
                error_message=error,
            )
            documents[status] = document
            if with_original:
                gridfs_payloads[document["_id"]] = stored_bytes

        # Historical state is kept distinct from the five official states.
        legacy = documents["legacy-paused"]
        await repository.collection.update_one(
            {"_id": legacy["_id"]}, {"$set": {"status": "legacy-paused"}}
        )
        legacy["status"] = "legacy-paused"

        before_documents = {
            document_id: await repository.collection.find_one({"_id": document_id})
            for document_id in document_ids
        }
        gridfs = GridFSRepository(db.db)
        before_files = {
            file_id: await db.db["fs.files"].find_one({"_id": file_id})
            for file_id in file_ids
        }
        before_chunks = {
            file_id: await db.db["fs.chunks"].find(
                {"files_id": file_id}
            ).sort("n", 1).to_list(length=None)
            for file_id in file_ids
        }

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            individual_bodies = {}
            for key, document in documents.items():
                response = await client.get(f"/documents/{document['_id']}")
                assert response.status_code == 200
                body = response.json()
                expected_error = None
                if document["status"] == "failed":
                    expected_error = (
                        document["error_message"]
                        if document["error_message"] == TECHNICAL_PUBLIC_ERROR
                        else GENERIC_PUBLIC_ERROR
                    )
                _assert_public_body(body, document, expected_error=expected_error)
                individual_bodies[document["_id"]] = body

            listing = await client.get("/documents")
            assert listing.status_code == 200
            listed = {
                item["id"]: item
                for item in listing.json()
                if item["id"] in {str(document_id) for document_id in document_ids}
            }
            assert set(listed) == {str(document_id) for document_id in document_ids}
            for document_id, individual in individual_bodies.items():
                assert listed[str(document_id)] == individual

            # Existing documents across all states cannot be publicly mutated.
            for document in documents.values():
                patch = await client.patch(
                    f"/documents/{document['_id']}",
                    json={
                        "status": "completed",
                        "content": "attacker result",
                        "page_count": 99,
                        "error_message": "attacker error",
                        "file_id": str(ObjectId()),
                        "upload_owner_id": "attacker-owner",
                        "upload_fencing_token": "attacker-upload-fence",
                        "worker_id": "attacker-worker",
                        "fencing_token": "attacker-worker-fence",
                    },
                )
                deletion = await client.delete(f"/documents/{document['_id']}")
                assert patch.status_code == 405
                assert deletion.status_code == 405

            # Race a read and both rejected mutations against active ownership metadata.
            active = documents["processing"]
            get_response, patch_response, delete_response = await asyncio.gather(
                client.get(f"/documents/{active['_id']}"),
                client.patch(
                    f"/documents/{active['_id']}",
                    json={"status": "completed", "fencing_token": "stale"},
                ),
                client.request(
                    "DELETE",
                    f"/documents/{active['_id']}",
                    json={"confirm": True},
                ),
            )
            assert get_response.status_code == 200
            assert patch_response.status_code == 405
            assert delete_response.status_code == 405
            assert set(get_response.json()) == PUBLIC_FIELDS

        # Exact MongoDB document snapshots survive every public request unchanged.
        for document_id, before in before_documents.items():
            assert await repository.collection.find_one({"_id": document_id}) == before

        # Real GridFS file/chunk metadata, identity, payload and digest survive too.
        for document_id, payload in gridfs_payloads.items():
            file_id = before_documents[document_id]["file_id"]
            assert await db.db["fs.files"].find_one({"_id": file_id}) == before_files[
                file_id
            ]
            chunks = await db.db["fs.chunks"].find(
                {"files_id": file_id}
            ).sort("n", 1).to_list(length=None)
            assert chunks == before_chunks[file_id]
            info = await gridfs.stat(file_id)
            stored = await gridfs.read(file_id)
            assert info is not None
            assert info.file_id == file_id
            assert info.length == len(payload)
            assert info.metadata["document_id"] == str(document_id)
            assert info.metadata["checksum"] == before_documents[document_id][
                "checksum"
            ]
            assert stored == payload
            assert hashlib.sha256(stored).hexdigest() == hashlib.sha256(
                payload
            ).hexdigest()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_real_reception_ticket_status_url_returns_pending_document():
    async with _real_api_environment() as (
        db,
        repository,
        _service,
        document_ids,
        file_ids,
        checksums,
    ):
        token = uuid.uuid4().hex
        pdf_bytes = _make_pdf(token)
        checksum = hashlib.sha256(pdf_bytes).hexdigest()
        checksums.add(checksum)
        gridfs = GridFSRepository(db.db)

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            accepted = await client.post(
                "/documents/",
                files={
                    "file": (
                        f"ticket-{token}.pdf",
                        pdf_bytes,
                        "application/pdf",
                    )
                },
            )
            assert accepted.status_code == 202
            ticket = accepted.json()
            document_id = ObjectId(ticket["document_id"])
            document_ids.add(document_id)
            stored_document = await repository.collection.find_one(
                {"_id": document_id}
            )
            assert stored_document is not None
            if isinstance(stored_document.get("file_id"), ObjectId):
                file_ids.add(stored_document["file_id"])

            status_response = await client.get(ticket["status_url"])

        assert status_response.status_code == 200
        body = status_response.json()
        assert body["id"] == ticket["document_id"]
        assert body["status"] == "pending"
        assert body["created_at"] == ticket["created_at"]
        assert (body["content"], body["page_count"], body["error_message"]) == (
            None,
            None,
            None,
        )
        assert set(body) == PUBLIC_FIELDS
        assert INTERNAL_FIELDS.isdisjoint(body)
        assert stored_document["checksum"] == checksum
        assert stored_document["file_id"] is not None
        file_id = stored_document["file_id"]
        file_info = await gridfs.stat(file_id)
        stored_bytes = await gridfs.read(file_id)
        assert file_info is not None
        assert file_info.file_id == file_id
        assert file_info.length == len(pdf_bytes)
        assert file_info.metadata["document_id"] == ticket["document_id"]
        assert file_info.metadata["checksum"] == checksum
        assert stored_bytes == pdf_bytes
        assert hashlib.sha256(stored_bytes).hexdigest() == checksum
