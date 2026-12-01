import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from bson import ObjectId
from fastapi.testclient import TestClient
from pydantic import SecretStr

from src.config.config import settings
from src.database.mongodb import db_connection
from src.main import app
from src.repository.cycle_history import ProcessingCycleHistoryTooLargeError
from src.core.exceptions import DatabaseUnavailableError
from src.repository.processing_repository import (
    ManualRetryAcknowledgement,
    ManualRetryResolution,
)


RETRY_TOKEN = "retry_" + "a" * 40
READ_TOKEN = "read_" + "b" * 40
DOC_ID = str(ObjectId())


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(
        settings,
        "admin_retry_credentials_json",
        SecretStr(
            json.dumps([
                {
                    "token": RETRY_TOKEN,
                    "principal_id": "operator-retry",
                    "permissions": ["documents:retry"],
                },
                {
                    "token": READ_TOKEN,
                    "principal_id": "operator-read",
                    "permissions": ["documents:read"],
                },
            ])
        ),
    )
    return TestClient(app)


def test_missing_or_invalid_bearer_is_401_without_retry(client):
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
    ) as retry:
        assert client.post(f"/admin/documents/{DOC_ID}/retry").status_code == 401
        assert (
            client.post(
                f"/admin/documents/{DOC_ID}/retry",
                headers={"Authorization": "Bearer invalid"},
            ).status_code
            == 401
        )
    retry.assert_not_awaited()


def test_valid_principal_without_permission_is_403_without_retry(client):
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
    ) as retry:
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={"Authorization": f"Bearer {READ_TOKEN}"},
        )
    assert response.status_code == 403
    retry.assert_not_awaited()


@pytest.mark.parametrize(
    ("resolution", "expected_status"),
    [
        (ManualRetryAcknowledgement("new-cycle"), 202),
        (ManualRetryResolution.GUARD_REJECTED, 409),
        (ManualRetryResolution.OBSERVED_UNCONFIRMED, 503),
        (ManualRetryResolution.UNKNOWN, 503),
    ],
)
def test_retry_resolution_http_contract(client, monkeypatch, resolution, expected_status):
    collection = MagicMock()
    collection.find_one = AsyncMock(
        return_value=(
            {"status": "pending", "processing_cycle_id": "new-cycle"}
            if isinstance(resolution, ManualRetryAcknowledgement)
            else {"_id": ObjectId(DOC_ID)}
        )
    )
    db = MagicMock()
    db.__getitem__.return_value = collection
    monkeypatch.setattr(db_connection, "db", db)
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
        return_value=resolution,
    ) as retry:
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={
                "Authorization": f"Bearer {RETRY_TOKEN}",
                "X-Correlation-ID": "admin-correlation",
            },
        )
    assert response.status_code == expected_status
    retry.assert_awaited_once_with(DOC_ID, "admin-correlation")
    if expected_status == 202:
        assert response.json() == {
            "document_id": DOC_ID,
            "status": "pending",
            "processing_cycle_id": resolution.processing_cycle_id,
        }


def test_missing_document_is_404(client, monkeypatch):
    collection = MagicMock()
    collection.find_one = AsyncMock(return_value=None)
    db = MagicMock()
    db.__getitem__.return_value = collection
    monkeypatch.setattr(db_connection, "db", db)
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
        return_value=ManualRetryResolution.GUARD_REJECTED,
    ):
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={"Authorization": f"Bearer {RETRY_TOKEN}"},
        )
    assert response.status_code == 404


def test_admin_is_disabled_without_valid_secret_configuration(client, monkeypatch):
    monkeypatch.setattr(
        settings, "admin_retry_credentials_json", SecretStr("not-json")
    )
    assert client.post(f"/admin/documents/{DOC_ID}/retry").status_code == 401
    response = client.post(
        f"/admin/documents/{DOC_ID}/retry",
        headers={"Authorization": f"Bearer {RETRY_TOKEN}"},
    )
    assert response.status_code == 503


def test_audit_event_contains_principal_but_not_credentials_or_raw_correlation(
    client, monkeypatch, caplog
):
    from src.core.logging_config import JsonFormatter

    collection = MagicMock()
    collection.find_one = AsyncMock(
        return_value={"status": "pending", "processing_cycle_id": "safe-cycle"}
    )
    db = MagicMock()
    db.__getitem__.return_value = collection
    monkeypatch.setattr(db_connection, "db", db)
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
        return_value=ManualRetryAcknowledgement("safe-cycle"),
    ):
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={
                "Authorization": f"Bearer {RETRY_TOKEN}",
                "X-Correlation-ID": "private-original-correlation",
            },
        )
    assert response.status_code == 202
    record = next(
        record for record in caplog.records
        if getattr(record, "event", None) == "admin_document_retry"
    )
    rendered = JsonFormatter("ms3-crud").format(record)
    assert record.principal_id == "operator-retry"
    assert RETRY_TOKEN not in rendered
    assert "private-original-correlation" not in rendered


def test_ack_response_uses_created_cycle_when_worker_already_advanced(client, monkeypatch):
    collection = MagicMock()
    # This would be the state visible if the API did a post-ACK read.
    collection.find_one = AsyncMock(
        return_value={
            "status": "processing",
            "processing_cycle_id": "worker-advanced-cycle",
        }
    )
    db = MagicMock()
    db.__getitem__.return_value = collection
    monkeypatch.setattr(db_connection, "db", db)
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
        return_value=ManualRetryAcknowledgement("cycle-created-by-admin-retry"),
    ):
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={"Authorization": f"Bearer {RETRY_TOKEN}"},
        )
    assert response.status_code == 202
    assert response.json() == {
        "document_id": DOC_ID,
        "status": "pending",
        "processing_cycle_id": "cycle-created-by-admin-retry",
    }
    collection.find_one.assert_not_awaited()


@pytest.mark.parametrize(
    ("error", "expected_status", "expected_reason"),
    [
        (DatabaseUnavailableError(), 503, "mongo_unavailable"),
        (RuntimeError("sensitive database detail"), 500, "repository_error"),
        (
            ProcessingCycleHistoryTooLargeError("sensitive BSON detail"),
            409,
            "history_limit_rejected",
        ),
    ],
)
def test_retry_repository_errors_are_controlled_and_audited(
    client, monkeypatch, caplog, error, expected_status, expected_reason
):
    monkeypatch.setattr(db_connection, "db", MagicMock())
    with patch(
        "src.api.admin_api.ProcessingRepository.retry_failed_document",
        new_callable=AsyncMock,
        side_effect=error,
    ):
        response = client.post(
            f"/admin/documents/{DOC_ID}/retry",
            headers={
                "Authorization": f"Bearer {RETRY_TOKEN}",
                "X-Correlation-ID": "private-error-correlation",
            },
        )
    assert response.status_code == expected_status
    assert "sensitive" not in response.text
    record = next(
        record for record in caplog.records
        if getattr(record, "event", None) == "admin_document_retry"
    )
    assert record.reason == expected_reason
    assert RETRY_TOKEN not in record.getMessage()
    assert "private-error-correlation" not in record.getMessage()
