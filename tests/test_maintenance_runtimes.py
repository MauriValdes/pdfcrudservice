import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from src.maintenance.backup_dump import DumpRequest
from src.maintenance.backup_runtime import BackupRuntimeConfig, OfflineBackupRuntime
from src.maintenance.backup_restore import RestoreError, RestoreTarget
from src.maintenance.restore_runtime import (
    BackupRestoreWorkflow,
    RestorePreflightEvidence,
    VerifiedRestorePreflight,
)


class Provider:
    def __init__(self, *, verified=True, simulated=False, age=0, **changes):
        self.verified = verified
        self.simulated = simulated
        self.age = age
        self.changes = changes

    def inspect(self, _target):
        details = {
            "instance_id": "restore-1",
            "database": "stage_restore",
            "endpoint": "restore-db:27017",
            "authenticated_user": "restore_user",
            "destination_empty": True,
            "isolated": True,
            "source_reachable": False,
            "api_active": False,
            "worker_active": False,
            "maintenance_active": False,
            "credential_valid": True,
            "restore_role_minimal": True,
            "mongo_version": "8.0.5",
        }
        details.update(self.changes)
        return RestorePreflightEvidence(
            self.verified,
            self.simulated,
            datetime.now(timezone.utc) - timedelta(seconds=self.age),
            details,
        )


def restore_target():
    return RestoreTarget(
        uri="mongodb://restore_user:secret@restore-db:27017/stage_restore",
        database="stage_restore",
        instance_id="restore-1",
        allowlisted_instance_id="restore-1",
        isolated=True,
        source_instance_id="production-1",
    )


@pytest.mark.parametrize(
    "provider",
    [
        Provider(verified=False),
        Provider(simulated=True),
        Provider(age=31),
        Provider(source_reachable=True),
        Provider(destination_empty=False),
        Provider(instance_id="other"),
    ],
)
def test_restore_preflight_rejects_unverified_or_incompatible_evidence(provider):
    with pytest.raises(RestoreError):
        VerifiedRestorePreflight(provider).inspect(restore_target())


def test_restore_preflight_maps_complete_verified_evidence():
    result = VerifiedRestorePreflight(Provider()).inspect(restore_target())
    assert result["empty"] is True
    assert result["isolated"] is True
    assert result["source_reachable"] is False
    assert result["restore_role_minimal"] is True
    assert result["instance_id"] == "restore-1"


def test_validation_target_is_bound_to_completed_restore_evidence():
    evidence = {
        "status": "completed",
        "processing_enabled": False,
        "target_instance_id": "restore-1",
        "database": "stage_restore",
        "sha256": "a" * 64,
        "backup": "backup-20260101T000000Z-run",
        "restore_lock_path": "/var/lock/restore",
        "restore_run_id": "run-1",
    }
    target = BackupRestoreWorkflow.validation_target(restore_target(), evidence)
    assert target["backup_sha256"] == "a" * 64
    assert target["restore_run_id"] == "run-1"
    assert target["processing_enabled"] is False
    evidence["status"] = "partial"
    with pytest.raises(RestoreError, match="durable restore evidence"):
        BackupRestoreWorkflow.validation_target(restore_target(), evidence)


def test_backup_runtime_disabled_by_default_is_inert(tmp_path):
    config = BackupRuntimeConfig(
        destination_directory=tmp_path / "backups",
        temporary_directory=tmp_path / "tmp",
        lock_path=tmp_path / "operator.lock",
        journal_path=tmp_path / "maintenance.jsonl",
        request=DumpRequest(
            uri="mongodb://backup:secret@mongo:27017/processed_pdfs",
            database="processed_pdfs",
            collections=("processed_pdfs", "fs.files", "fs.chunks"),
        ),
        mongo_version="8.0.0",
    )
    runtime = OfflineBackupRuntime(
        config, dump_runner=object(), archive_verifier=object()
    )
    called = []

    async def open_window():
        called.append(True)

    asyncio.run(runtime.run_daily(open_window))
    assert called == []
    assert not (tmp_path / "backups").exists()


def test_backup_runtime_authorizes_request_database_for_manifest_validation(
    tmp_path,
):
    config = BackupRuntimeConfig(
        enabled=True,
        destination_directory=tmp_path / "backups",
        temporary_directory=tmp_path / "tmp",
        lock_path=tmp_path / "operator.lock",
        journal_path=tmp_path / "maintenance.jsonl",
        request=DumpRequest(
            uri="mongodb://backup:secret@mongo:27017/b5_source_data",
            database="b5_source_data",
            collections=("processed_pdfs", "fs.files", "fs.chunks"),
        ),
        mongo_version="8.0.0",
    )

    runtime = OfflineBackupRuntime(
        config, dump_runner=object(), archive_verifier=object()
    )

    assert runtime.scheduler.expected_database == config.request.database


def test_backup_runtime_requires_enabled_flag_before_manual_execution(tmp_path):
    config = BackupRuntimeConfig(
        enabled=False,
        destination_directory=tmp_path / "backups",
        temporary_directory=tmp_path / "tmp",
        lock_path=tmp_path / "operator.lock",
        journal_path=tmp_path / "maintenance.jsonl",
        request=DumpRequest(
            uri="mongodb://backup:secret@mongo:27017/processed_pdfs",
            database="processed_pdfs",
            collections=("processed_pdfs", "fs.files", "fs.chunks"),
        ),
        mongo_version="8.0.0",
    )
    runtime = OfflineBackupRuntime(
        config, dump_runner=object(), archive_verifier=object()
    )

    async def run():
        with pytest.raises(Exception, match="disabled"):
            await runtime.run_once(None)

    asyncio.run(run())
