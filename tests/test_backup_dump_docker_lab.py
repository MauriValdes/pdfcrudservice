"""One opt-in real mongodump run through the approved 6.9.2 Docker lab."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import quote

import pytest
from bson import ObjectId

from src.maintenance.backup_dump import (
    BackupDumpFailed,
    BackupVerificationError,
    AtomicBackupPublisher,
    DockerExecMongoDumpRunner,
    DockerMongoRestoreVerifier,
    DumpRequest,
    TemporaryMongoDump,
)
from src.maintenance.docker_offline_adapter import DockerOfflineAdapter
from src.maintenance.offline_maintenance import (
    OfflineMaintenance,
    OfflineSettings,
    Phase,
    read_journal,
)

SERVICE_ROOT = Path(__file__).resolve().parents[1]
TEMP_ROOT = Path("/var/tmp")


@pytest.mark.integration
@pytest.mark.docker_lab
def test_real_mongodump_runs_with_backup_identity_inside_exclusive_window():
    if os.environ.get("PDF_BACKUP_DOCKER_LAB") != "1":
        pytest.skip("set PDF_BACKUP_DOCKER_LAB=1 for the single disposable run")
    if os.environ.get("DOCKER_HOST") != "unix:///run/docker-stage6/docker.sock":
        pytest.fail("integration must use the dedicated Ubuntu WSL Docker daemon")
    if shutil.which("docker") is None:
        pytest.fail("Docker CLI is unavailable in the Ubuntu WSL environment")

    lab = _load_approved_lab()
    project = f"pdfcrud-backup-{os.getpid()}-{secrets.token_hex(5)}".lower()
    env = {
        **os.environ,
        "LAB_ROOT_PASSWORD": secrets.token_hex(24),
        "LAB_WRITER_PASSWORD": secrets.token_hex(24),
        "LAB_OFFLINE_PASSWORD": secrets.token_hex(24),
        "LAB_BACKUP_PASSWORD": secrets.token_hex(24),
    }
    docker = lab.Docker(project, env)
    owns_project = False
    try:
        tools = subprocess.run(
            [
                "docker", "run", "--pull=never", "--rm", "mongo:8.0.38",
                "mongorestore", "--version",
            ],
            env=env,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            timeout=30,
            check=False,
        )
        assert tools.returncode == 0, (
            "existing mongo:8.0.38 image does not provide mongorestore: "
            + tools.stderr[-400:]
        )
        assert "100.20.1" in tools.stdout
        lab._assert_no_name_collision(project)
        docker.run("config", "--quiet")
        owns_project = True
        docker.run(
            "up", "-d", "--build", "--wait",
            "mongo", "writer", "restart_probe", "external",
            timeout=360,
        )
        docker.run(
            "--profile", "controller", "up", "-d", "--wait",
            "controller", timeout=180,
        )
        docker.run("--profile", "offline", "create", "offline", timeout=180)

        mongo_before = docker.inspect("mongo")
        assert mongo_before["NetworkSettings"]["Ports"]["27017/tcp"] is None
        mongo_id = mongo_before["Id"]
        mongo_volume_before = _mongo_volume(docker, project)
        _seed_synthetic_gridfs(docker)

        adapter = lab._lab_adapter(project, env)
        with tempfile.TemporaryDirectory(
            prefix="pdf-stage6-backup-", dir=TEMP_ROOT
        ) as temp_dir:
            os.chmod(temp_dir, 0o700)
            state_dir = Path(temp_dir) / "state"
            archive_dir = Path(temp_dir) / "archives"
            state_dir.mkdir(mode=0o700)
            archive_dir.mkdir(mode=0o700)
            published_dir = Path(temp_dir) / "published"
            published_dir.mkdir(mode=0o700)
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

            async def dump_in_window():
                opened = await controller.run()
                if opened.window is None:
                    tail = [
                        (row.get("phase"), row.get("event"), row.get("operation"))
                        for row in read_journal(journal_path)[-10:]
                    ]
                    pytest.fail(
                        f"real offline window failed: {opened.reason}; "
                        f"journal_tail={tail!r}"
                    )
                window = opened.window
                try:
                    assert opened.phase is Phase.RECONCILE
                    assert opened.safe_to_mutate is False
                    assert window.run_id == opened.run_id

                    mongo_after = docker.inspect("mongo")
                    assert mongo_after["Id"] == mongo_id
                    assert mongo_after["NetworkSettings"]["Ports"]["27017/tcp"] is None
                    assert set(mongo_after["NetworkSettings"]["Networks"]) == {
                        f"{project}_offline"
                    }
                    assert _mongo_volume(docker, project) == mongo_volume_before
                    for writer_name in ("writer", "restart_probe"):
                        writer = docker.inspect(writer_name)
                        assert writer["State"]["Status"] == "exited"
                        assert writer["HostConfig"]["RestartPolicy"]["Name"] == "no"

                    offline = docker.inspect("offline")
                    runner = DockerExecMongoDumpRunner(offline["Id"])
                    db_name = "isolation_lab"
                    collections = (
                        "processed_pdfs",
                        "fs.files",
                        "fs.chunks",
                    )
                    bad_request = DumpRequest(
                        uri=(
                            f"mongodb://pdf_mongo_backup:wrong-credential@"
                            f"{adapter._mongo_ips['offline']}:27017/{db_name}"
                            f"?authSource={db_name}&directConnection=true"
                        ),
                        database=db_name,
                        collections=collections,
                    )
                    with pytest.raises(BackupDumpFailed):
                        await TemporaryMongoDump(
                            runner,
                            temporary_directory=archive_dir,
                            timeout_seconds=120,
                        ).dump(window, bad_request)
                    assert not list(archive_dir.glob("mongo-dump-*"))
                    await window.assert_active()

                    password = quote(env["LAB_BACKUP_PASSWORD"], safe="")
                    request = DumpRequest(
                        uri=(
                            f"mongodb://pdf_mongo_backup:{password}@"
                            f"{adapter._mongo_ips['offline']}:27017/{db_name}"
                            f"?authSource={db_name}&directConnection=true"
                        ),
                        database=db_name,
                        collections=collections,
                    )
                    archive = await TemporaryMongoDump(
                        runner,
                        temporary_directory=archive_dir,
                        timeout_seconds=120,
                    ).dump(window, request)
                    assert archive.parent == archive_dir
                    assert archive.name.endswith(".archive.tmp")
                    assert archive.stat().st_mode & 0o777 == 0o600
                    contents = archive.read_bytes()
                    for collection in collections:
                        assert collection.encode() in contents
                    tool_version = "100.20.1"
                    mongo_version_output = docker.exec("mongo", "mongod", "--version")
                    mongo_version = next(
                        line.split("v", 1)[1].strip()
                        for line in mongo_version_output.splitlines()
                        if line.startswith("db version v")
                    )
                    verifier = DockerMongoRestoreVerifier(
                        image="mongo:8.0.38", tools_version=tool_version
                    )
                    publisher = AtomicBackupPublisher(
                        published_dir,
                        verifier,
                        mongo_version=mongo_version,
                        tools_version=tool_version,
                        journal_path=journal_path,
                    )
                    valid_backup = await publisher.publish(
                        archive,
                        request=request,
                        run_id=window.run_id,
                        dump_succeeded=True,
                    )
                    manifest = json.loads(
                        (valid_backup / "manifest.json").read_text()
                    )
                    checksum = __import__("hashlib").sha256(contents).hexdigest()
                    assert manifest["sha256"] == checksum
                    assert manifest["size_bytes"] == len(contents)
                    assert manifest["validation"]["passed"] is True
                    assert manifest["mongo_version"] == mongo_version
                    for namespace in collections:
                        assert namespace.encode() in contents

                    invalid_archive = archive_dir / "mongo-dump-invalid.archive.tmp"
                    invalid_archive.write_bytes(b"not a MongoDB archive")
                    window.journal.append(
                        window.run_id,
                        Phase.BACKUP,
                        "backup_dump_completed",
                        database=request.database,
                        collections=list(request.collections),
                        bytes_written=invalid_archive.stat().st_size,
                        temporary_name=invalid_archive.name,
                    )
                    with pytest.raises(BackupVerificationError):
                        await publisher.publish(
                            invalid_archive,
                            request=request,
                            run_id=window.run_id,
                            dump_succeeded=True,
                        )
                    assert len(list(published_dir.iterdir())) == 1
                    await window.assert_active()
                    assert len(list(archive_dir.glob("mongo-dump-*"))) == 2
                    evidence_path = Path("/var/tmp") / (
                        f"pdfcrud-stage6-6.13.2-{project}.json"
                    )
                    evidence = {
                        "result": "passed",
                        "tools_version": tool_version,
                        "mongo_version": mongo_version,
                        "archive_size_bytes": len(contents),
                        "sha256": checksum,
                        "namespaces": list(collections),
                        "dry_run": "passed",
                        "invalid_archive": "rejected",
                        "manifest": manifest,
                    }
                    descriptor = os.open(
                        evidence_path,
                        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                        0o600,
                    )
                    with os.fdopen(descriptor, "w", encoding="utf-8") as evidence_file:
                        json.dump(evidence, evidence_file, sort_keys=True, indent=2)
                    print(f"Sanitized integration evidence: {evidence_path}")
                finally:
                    await window.close()

            asyncio.run(dump_in_window())
            records = read_journal(journal_path)
            dump_events = [
                row["event"] for row in records
                if row["event"].startswith("backup_dump_")
            ]
            assert dump_events == [
                "backup_dump_started",
                "backup_dump_failed",
                "backup_dump_started",
                "backup_dump_completed",
                "backup_dump_completed",
            ]
            assert len({row["run_id"] for row in records}) == 1
            assert records[-1]["event"] == "offline_window_closed"
            assert all(
                env["LAB_BACKUP_PASSWORD"] not in json.dumps(row) for row in records
            )
    finally:
        if owns_project:
            docker.run(
                "--profile", "controller", "--profile", "offline",
                "down", "--volumes", "--remove-orphans", timeout=180,
            )
            assert not any(lab._project_resources(project).values())


def _load_approved_lab():
    import importlib.util
    import sys

    infrastructure = SERVICE_ROOT.parent / "pdfinfraestructure"
    lab_path = infrastructure / "tests" / "test_mongo_isolation_lab.py"
    if not lab_path.is_file():
        pytest.fail("the approved sibling 6.9.2 lab checkout is required")
    if str(infrastructure) not in sys.path:
        sys.path.insert(0, str(infrastructure))
    spec = importlib.util.spec_from_file_location(
        "_approved_mongo_isolation_lab", lab_path
    )
    if spec is None or spec.loader is None:
        pytest.fail("could not load approved Docker lab helpers")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _mongo_volume(docker, project):
    mongo = docker.inspect("mongo")
    mounts = [
        (mount["Name"], mount["Destination"])
        for mount in mongo["Mounts"]
        if mount["Destination"] == "/data/db"
    ]
    assert mounts == [(f"{project}_mongo_data", "/data/db")]
    return mounts


def _seed_synthetic_gridfs(docker):
    document_id, file_id = ObjectId(), ObjectId()
    payload = b"%PDF-1.7\nStage 6.13.1 disposable backup fixture\n%%EOF"
    script = """
import hashlib, os
from bson import ObjectId
from gridfs import GridFSBucket
from pymongo import MongoClient
db = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000).get_database()
doc_id, file_id, payload = ObjectId(%r), ObjectId(%r), %r
checksum = hashlib.sha256(payload).hexdigest()
db["processed_pdfs"].insert_one({
    "_id": doc_id, "filename": "backup-fixture.pdf", "status": "completed",
    "checksum": checksum, "size_bytes": len(payload), "file_id": file_id,
})
GridFSBucket(db).upload_from_stream_with_id(
    file_id, "backup-fixture.pdf", payload,
    metadata={"document_id": str(doc_id), "checksum": checksum},
)
print("SYNTHETIC_BACKUP_DATA_READY")
""" % (str(document_id), str(file_id), payload)
    assert docker.exec("writer", "python", "-c", script, timeout=20) == (
        "SYNTHETIC_BACKUP_DATA_READY"
    )
