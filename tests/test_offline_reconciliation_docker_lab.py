"""Single-run integration of the existing 6.9.2 Docker lab and 6.10 reconcile."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import shutil
import subprocess
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from bson import ObjectId
from motor.motor_asyncio import AsyncIOMotorClient

SERVICE_ROOT = Path(__file__).resolve().parents[1]

from src.config.config import settings
from src.maintenance.docker_offline_adapter import DockerOfflineAdapter
from src.maintenance.offline_maintenance import (
    OfflineMaintenance,
    OfflineSettings,
    Phase,
    ProtocolError,
    read_journal,
)
from src.maintenance.offline_reconciliation import (
    AnomalyClass,
    OfflineAction,
    OfflineInventoryScanner,
    OfflineReconciler,
)
from src.repository.document_repository import DocumentRepository
from src.repository.gridfs_cleanup_repository import GridFSCleanupRepository
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import ProcessingRepository


@pytest.mark.integration
@pytest.mark.docker_lab
def test_real_docker_window_reconciles_in_isolated_mongo():
    if os.environ.get("PDF_OFFLINE_DOCKER_LAB") != "1":
        pytest.skip("set PDF_OFFLINE_DOCKER_LAB=1 to run the disposable Ubuntu WSL lab")
    docker_cli = shutil.which("docker")
    if docker_cli is None:
        pytest.fail("the opt-in lab requires Docker CLI in the dedicated WSL distribution")
    daemon_host = os.environ.get("DOCKER_HOST", "")
    if daemon_host != "unix:///run/docker-stage6/docker.sock":
        pytest.fail("integration must use the dedicated Ubuntu WSL Docker daemon")
    lab = _load_approved_lab()
    project = f"pdfcrud-reconcile-{os.getpid()}-{secrets.token_hex(5)}".lower()
    env = {
        **os.environ,
        "LAB_ROOT_PASSWORD": secrets.token_hex(24),
        "LAB_WRITER_PASSWORD": secrets.token_hex(24),
        "LAB_OFFLINE_PASSWORD": secrets.token_hex(24),
    }
    docker = lab.Docker(project, env)
    owns_project = False
    try:
        lab._assert_no_name_collision(project)
        docker.run("config", "--quiet")
        owns_project = True
        docker.run(
            "up", "-d", "--build", "--wait",
            "mongo", "writer", "restart_probe", "external", timeout=240,
        )
        docker.run("--profile", "controller", "up", "-d", "--wait", "controller", timeout=180)
        docker.run("--profile", "offline", "create", "offline", timeout=180)

        mongo_before = docker.inspect("mongo")
        assert mongo_before["NetworkSettings"]["Ports"]["27017/tcp"] is None
        mongo_id_before = mongo_before["Id"]
        volume_name = f"{project}_mongo_data"
        volume_before = _docker_inspect("volume", volume_name)
        fixture = _seed_original(docker)

        adapter = lab._lab_adapter(project, env)
        with tempfile.TemporaryDirectory(prefix="pdfcrud-6.10-lab-") as state_dir:
            state_dir = Path(state_dir)
            journal_path = state_dir / "journal.jsonl"
            controller = OfflineMaintenance(
                DockerOfflineAdapter(adapter),
                journal_path=journal_path,
                lock_path=state_dir / "operator.lock",
                settings=OfflineSettings(
                    operation_timeout_seconds=180,
                    total_timeout_seconds=900,
                ),
            )

            async def reconcile_in_window():
                opened = await controller.run()
                if opened.window is None:
                    tail = [
                        (r.get("phase"), r.get("event"), r.get("operation"))
                        for r in read_journal(journal_path)[-10:]
                    ]
                    pytest.fail(
                        f"real Docker preflight/window failed: {opened.reason}; "
                        f"journal_tail={tail!r}"
                    )
                window = opened.window
                try:
                    assert opened.phase is Phase.RECONCILE
                    assert opened.safe_to_mutate is False
                    assert window.run_id == opened.run_id

                    mongo_after_recovery = docker.inspect("mongo")
                    assert mongo_after_recovery["Id"] == mongo_id_before
                    assert mongo_after_recovery["NetworkSettings"]["Ports"]["27017/tcp"] is None
                    assert set(mongo_after_recovery["NetworkSettings"]["Networks"]) == {
                        f"{project}_offline"
                    }
                    assert lab._mongo_network_ip(
                        mongo_after_recovery, project, "offline"
                    ) == adapter._mongo_ips["offline"]
                    volume_after = _docker_inspect("volume", volume_name)
                    assert volume_after["Name"] == volume_before["Name"]
                    assert volume_after["CreatedAt"] == volume_before["CreatedAt"]
                    assert volume_after["Labels"] == volume_before["Labels"]
                    for writer_service in ("writer", "restart_probe"):
                        writer = docker.inspect(writer_service)
                        assert writer["State"]["Status"] == "exited"
                        assert writer["HostConfig"]["RestartPolicy"]["Name"] == "no"

                    uri = (
                        f"mongodb://offline:{env['LAB_OFFLINE_PASSWORD']}@"
                        f"{adapter._mongo_ips['offline']}:27017/isolation_lab"
                        "?authSource=isolation_lab&directConnection=true"
                    )
                    client = AsyncIOMotorClient(
                        uri, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000
                    )
                    try:
                        db = client.get_database("isolation_lab")
                        gridfs = GridFSRepository(db)
                        processing = ProcessingRepository(db)
                        cleanup = GridFSCleanupRepository(
                            db, gridfs_repository=gridfs
                        )
                        scanner = OfflineInventoryScanner(
                            db[settings.mongo_collection],
                            gridfs,
                            processing,
                            cleanup,
                            batch_size=50,
                            max_upload_bytes=1024 * 1024,
                        )
                        reconciler = OfflineReconciler(
                            scanner,
                            documents=db[settings.mongo_collection],
                            document_repository=DocumentRepository(db),
                            gridfs_repository=gridfs,
                            gridfs_cleanup_repository=cleanup,
                            processing_repository=processing,
                            window=window,
                        )
                        assert reconciler.journal is window.journal
                        assert reconciler.run_id == window.run_id
                        report = await scanner.scan_batch()
                        candidate = next(
                            item for item in report.items
                            if item.classification is AnomalyClass.COMPLETE_RECOVERABLE
                            and item._document_id == fixture["document_id"]
                        )
                        await window.assert_active()
                        result = await reconciler.execute(
                            candidate,
                            OfflineAction.ASSOCIATE_COMPLETE,
                            lease_until=datetime.now(timezone.utc) + timedelta(minutes=2),
                        )
                        assert result.outcome == "associated", result

                        persisted = await db[settings.mongo_collection].find_one(
                            {"_id": fixture["document_id"]}
                        )
                        assert persisted["status"] == "pending"
                        assert persisted["file_id"] == fixture["file_id"]
                        assert await gridfs.read(fixture["file_id"]) == fixture["content"]
                        assert await db["fs.files"].find_one(
                            {"_id": fixture["file_id"]}
                        ) is not None
                        assert await db["fs.chunks"].count_documents(
                            {"files_id": fixture["file_id"]}
                        ) == 1
                        await window.assert_active()
                    finally:
                        client.close()

                    journal_records = read_journal(journal_path)
                    assert {record["run_id"] for record in journal_records} == {
                        opened.run_id
                    }
                    assert any(
                        record.get("event") == "candidate_action_intent"
                        and record.get("operation") == "acquire_upload_ownership"
                        for record in journal_records
                    )
                    assert any(
                        record.get("event") == "candidate_operation_result"
                        and record.get("operation") == "finalize_upload"
                        and record.get("outcome") == "associated"
                        for record in journal_records
                    )
                finally:
                    await window.close()
                with pytest.raises(ProtocolError, match="revoked"):
                    await window.assert_active()
                assert read_journal(journal_path)[-1]["event"] == "offline_window_closed"

            asyncio.run(reconcile_in_window())
    finally:
        if owns_project:
            docker.run(
                "--profile", "controller", "--profile", "offline",
                "down", "--volumes", "--remove-orphans", timeout=120,
            )
            assert not any(lab._project_resources(project).values())


def _seed_original(docker):
    document_id, file_id = ObjectId(), ObjectId()
    content = b"%PDF-1.7\nDisposable offline reconciliation fixture\n%%EOF"
    filename = f"offline-{document_id}.pdf"
    script = """
import hashlib, json, os
from datetime import datetime, timedelta, timezone
from bson import ObjectId
from gridfs import GridFSBucket
from pymongo import MongoClient
doc_id = ObjectId(%r)
file_id = ObjectId(%r)
content = %r
filename = %r
checksum = hashlib.sha256(content).hexdigest()
owner, fence = "offline-lab-owner", "offline-lab-fence"
now = datetime.now(timezone.utc)
db = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000).get_database()
db["processed_pdfs"].insert_one({
    "_id": doc_id, "filename": filename, "status": "uploading",
    "checksum": checksum, "size_bytes": len(content), "upload_owner_id": owner,
    "upload_fencing_token": fence, "upload_lease_until": now - timedelta(minutes=2),
    "file_id": None, "created_at": now - timedelta(minutes=5),
    "updated_at": now - timedelta(minutes=2),
})
GridFSBucket(db).upload_from_stream_with_id(
    file_id, filename, content,
    metadata={"document_id": str(doc_id), "checksum": checksum,
              "upload_owner_id": owner, "upload_fencing_token": fence},
)
print(json.dumps({"document_id": str(doc_id), "file_id": str(file_id)}))
""" % (str(document_id), str(file_id), content, filename)
    response = json.loads(
        docker.exec("writer", "python", "-c", script, timeout=20)
    )
    assert response == {
        "document_id": str(document_id),
        "file_id": str(file_id),
    }
    return {
        "document_id": document_id,
        "file_id": file_id,
        "content": content,
    }


def _docker_inspect(resource_type, name):
    result = subprocess.run(
        ["docker", resource_type, "inspect", name],
        text=True,
        encoding="utf-8",
        errors="replace",
        capture_output=True,
        timeout=15,
        check=True,
    )
    return json.loads(result.stdout)[0]


def _load_approved_lab():
    import importlib.util
    import sys

    infra_root = SERVICE_ROOT.parent / "pdfinfraestructure"
    lab_path = infra_root / "tests" / "test_mongo_isolation_lab.py"
    if not lab_path.is_file():
        pytest.fail("opt-in lab requires the approved sibling 6.9.2 lab checkout")
    sys_path = str(infra_root)
    if sys_path not in sys.path:
        sys.path.insert(0, sys_path)
    spec = importlib.util.spec_from_file_location(
        "_approved_mongo_isolation_lab", lab_path
    )
    if spec is None or spec.loader is None:
        pytest.fail("could not load the approved 6.9.2 lab helpers")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
