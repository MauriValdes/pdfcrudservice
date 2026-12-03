import hashlib
import json
import os
from pathlib import Path

import pytest
from urllib.parse import urlsplit

from src.maintenance.backup_restore import (
    DockerExecMongoRestoreRunner,
    IsolatedBackupRestore,
    RestoreError,
    RestoreInterrupted,
    RestoreTarget,
    SubprocessMongoRestoreRunner,
)


class Preflight:
    def __init__(self, **changes):
        self.result = {
            "instance_id": "restore-instance-uuid",
            "database": "processed_pdfs",
            "empty": True,
            "api_active": False,
            "worker_active": False,
            "maintenance_active": False,
            "source_reachable": False,
            "credential_valid": True,
            "restore_role_minimal": True,
            "endpoint": "isolated:27017",
            "authenticated_user": "restore",
            "mongo_version": "8.0.2",
        }
        self.result.update(changes)

    def inspect(self, target):
        assert target.uri.startswith("mongodb://")
        return self.result


class Runner:
    def __init__(self, version="100.20.1", failure=None):
        self.tools_version, self.failure = version, failure
        self.args = None

    def version(self, *, timeout):
        return self.tools_version

    def restore(self, **kwargs):
        self.args = kwargs
        if self.failure:
            raise self.failure
        return "completed"


def setup_backup(tmp_path, *, database="processed_pdfs"):
    root = tmp_path / "backups"
    root.mkdir()
    data = b"synthetic archive content"
    digest = hashlib.sha256(data).hexdigest()
    stamp = "2026-01-01T00:00:00Z"
    name = "backup-20260101T000000Z-run"
    directory = root / name
    directory.mkdir()
    (directory / "archive.archive").write_bytes(data)
    manifest = {
        "created_at_utc": stamp, "mongo_version": "8.0.1",
        "tools_version": "100.20.1", "database": database,
        "collections": ["processed_pdfs", "fs.files", "fs.chunks"],
        "run_id": "run", "mode": "offline", "size_bytes": len(data),
        "sha256": digest,
        "validation": {"passed": True, "verifier": "test"},
    }
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return root, directory, manifest


def make_restore(
    tmp_path, root, preflight=None, runner=None, *,
    expected_backup_database="processed_pdfs",
    target_database="processed_pdfs",
):
    return IsolatedBackupRestore(
        backup_root=root, lock_path=tmp_path / "restore.lock",
        evidence_path=tmp_path / "restore-evidence.json",
        allowlist={"restore-instance-uuid"},
        database_allowlist={target_database},
        expected_backup_database=expected_backup_database,
        preflight=preflight or Preflight(), runner=runner or Runner(),
    )


def target(**changes):
    values = dict(uri="mongodb://restore:secret@isolated:27017/processed_pdfs",
                  database="processed_pdfs",
                  instance_id="restore-instance-uuid",
                  allowlisted_instance_id="restore-instance-uuid",
                  isolated=True, source_instance_id="source-instance-uuid")
    values.update(changes)
    return RestoreTarget(**values)


def test_restore_requires_explicit_target_backup_confirmation(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    with pytest.raises(RestoreError, match="confirmation"):
        restore.restore(backup, target(), confirmation="", services_stopped=True)


def test_restore_evidence_and_journal_share_run_and_backup_identity(tmp_path):
    from src.maintenance.offline_maintenance import read_journal

    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    chosen_target = target()
    result = restore.restore(
        backup, chosen_target,
        confirmation=restore.confirmation(chosen_target, backup, manifest["sha256"]),
        services_stopped=True,
    )
    evidence = json.loads(restore.evidence_path.read_text(encoding="utf-8"))
    journal = read_journal(restore.restore_journal_path)
    completion = next(record for record in journal
                      if record["event"] == "restore_completed")
    assert result["status"] == evidence["status"] == "completed"
    assert evidence["restore_run_id"]
    assert completion["run_id"] == evidence["restore_run_id"]
    assert completion["target_instance_id"] == evidence["target_instance_id"] == chosen_target.instance_id
    assert completion["database"] == evidence["database"] == chosen_target.database
    assert completion["backup"] == evidence["backup"] == backup.name
    assert completion["backup_sha256"] == evidence["sha256"] == manifest["sha256"]
    assert evidence["restore_lock_path"] == str(restore.lock_path.resolve())
    assert evidence["processing_enabled"] is False


def test_restore_persists_structured_sanitized_runner_failure_evidence(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    diagnostic = {
        "stage": "mongorestore",
        "exit_code": 2,
        "stderr": "not authorized",
        "arguments": {
            "namespace_includes": [
                "processed_pdfs.processed_pdfs",
                "processed_pdfs.fs.files",
                "processed_pdfs.fs.chunks",
            ],
            "namespace_from": "processed_pdfs.*",
            "namespace_to": "processed_pdfs.*",
        },
    }
    restore = make_restore(
        tmp_path,
        root,
        runner=Runner(failure=RestoreError("mongorestore rejected", evidence=diagnostic)),
    )
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])

    with pytest.raises(RestoreInterrupted):
        restore.restore(
            backup,
            target(),
            confirmation=confirmation,
            services_stopped=True,
        )

    evidence = json.loads((tmp_path / "restore-evidence.json").read_text())
    assert evidence["status"] == "partial"
    assert evidence["failure_diagnostic"] == diagnostic
    assert evidence["processing_enabled"] is False


def test_docker_restore_runner_sanitizes_and_records_create_stderr_and_effective_args(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace
    from src.maintenance.restore_context import RestoreContext

    uri = "mongodb://restore-user:restore-secret@mongo:27017/stage6_restore"
    context = RestoreContext(
        container_id="a" * 64,
        mongo_container_id="b" * 64,
        network="target_internal",
        docker="docker",
    )
    monkeypatch.setattr(
        "src.maintenance.restore_context.RestoreContext.inspect",
        lambda _self: {},
    )
    monkeypatch.setattr(
        "src.maintenance.backup_restore.subprocess.run",
        lambda *_args, **_kwargs: SimpleNamespace(
            returncode=64,
            stdout="",
            stderr=f"denied {uri} restore-secret",
        ),
    )
    archive = tmp_path / "selected.archive"
    archive.write_bytes(b"archive")
    runner = DockerExecMongoRestoreRunner(context)

    with pytest.raises(RestoreError) as raised:
        runner.restore(
            config=("uri: " + json.dumps(uri) + "\n").encode(),
            archive=archive,
            database="stage6_restore",
            namespaces=(
                "b5_source_data.processed_pdfs",
                "b5_source_data.fs.files",
                "b5_source_data.fs.chunks",
            ),
            timeout=30,
        )

    diagnostic = raised.value.evidence
    assert diagnostic["stage"] == "docker_create"
    assert diagnostic["exit_code"] == 64
    assert "denied" in diagnostic["stderr"]
    assert "restore-secret" not in json.dumps(diagnostic)
    assert "mongodb://" not in json.dumps(diagnostic)
    assert diagnostic["arguments"]["namespace_includes"] == [
        "b5_source_data.processed_pdfs",
        "b5_source_data.fs.files",
        "b5_source_data.fs.chunks",
    ]
    assert diagnostic["arguments"]["namespace_from"] == "b5_source_data.*"
    assert diagnostic["arguments"]["namespace_to"] == "stage6_restore.*"


def test_docker_restore_runner_records_sanitized_mongorestore_stderr(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace
    from src.maintenance.restore_context import RestoreContext

    uri = "mongodb://restore-user:restore-secret@mongo:27017/stage6_restore"
    context = RestoreContext(
        container_id="a" * 64,
        mongo_container_id="b" * 64,
        network="target_internal",
        docker="docker",
    )
    monkeypatch.setattr(
        "src.maintenance.restore_context.RestoreContext.inspect",
        lambda _self: {},
    )
    monkeypatch.setattr(
        "src.maintenance.restore_context.RestoreContext.verify_helper",
        lambda _self, _helper_id: {},
    )
    docker_calls = []

    def fake_run(command, **_kwargs):
        docker_calls.append(command)
        if command[1] == "create":
            return SimpleNamespace(returncode=0, stdout="c" * 64, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    class Process:
        returncode = 2

        def communicate(self, timeout):
            return b"", f"restore denied for {uri}; password=restore-secret".encode()

    monkeypatch.setattr(
        "src.maintenance.backup_restore.subprocess.run", fake_run
    )
    monkeypatch.setattr(
        "src.maintenance.backup_restore.subprocess.Popen",
        lambda *_args, **_kwargs: Process(),
    )
    archive = tmp_path / "selected.archive"
    archive.write_bytes(b"archive")
    runner = DockerExecMongoRestoreRunner(context)

    with pytest.raises(RestoreError) as raised:
        runner.restore(
            config=("uri: " + json.dumps(uri) + "\n").encode(),
            archive=archive,
            database="stage6_restore",
            namespaces=(
                "b5_source_data.processed_pdfs",
                "b5_source_data.fs.files",
                "b5_source_data.fs.chunks",
            ),
            timeout=30,
        )

    diagnostic = raised.value.evidence
    serialized = json.dumps(diagnostic)
    assert diagnostic["stage"] == "mongorestore"
    assert diagnostic["exit_code"] == 2
    assert "restore denied" in diagnostic["stderr"]
    assert "restore-secret" not in serialized
    assert "mongodb://" not in serialized
    assert diagnostic["arguments"]["namespace_from"] == "b5_source_data.*"
    assert diagnostic["arguments"]["namespace_to"] == "stage6_restore.*"
    assert [call[1] for call in docker_calls] == ["create", "rm"]
    create_call = docker_calls[0]
    assert create_call[create_call.index("--user") + 1] == (
        f"{os.getuid()}:{os.getgid()}" if os.name == "posix" else "0:0"
    )
    assert create_call.count("--mount") == 2
    assert all("readonly" in create_call[index + 1]
               for index, arg in enumerate(create_call) if arg == "--mount")


def test_restore_validates_configured_source_database_and_rejects_other_sources(
    tmp_path,
):
    root, backup, manifest = setup_backup(
        tmp_path, database="b5_source_data"
    )
    runner = Runner()
    destination_preflight = Preflight(database="stage6_restore")
    restore = make_restore(
        tmp_path,
        root,
        preflight=destination_preflight,
        runner=runner,
        expected_backup_database="b5_source_data",
        target_database="stage6_restore",
    )
    chosen_target = target(
        database="stage6_restore",
        uri="mongodb://restore:secret@isolated:27017/stage6_restore",
    )

    result = restore.restore(
        backup,
        chosen_target,
        confirmation=restore.confirmation(
            chosen_target, backup, manifest["sha256"]
        ),
        services_stopped=True,
    )

    assert result["status"] == "completed"
    assert runner.args["database"] == "stage6_restore"
    assert runner.args["namespaces"] == (
        "b5_source_data.processed_pdfs",
        "b5_source_data.fs.files",
        "b5_source_data.fs.chunks",
    )

    manifest["database"] = "other_source"
    (backup / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(RestoreError, match="backup"):
        restore._backup(backup)


def test_restore_rejects_corrupt_backup_before_preflight(tmp_path):
    root, backup, _ = setup_backup(tmp_path)
    (backup / "archive.archive").write_bytes(b"tampered")
    restore = make_restore(tmp_path, root)
    with pytest.raises(RestoreError, match="backup"):
        restore.restore(backup, target(), confirmation="anything",
                        services_stopped=True)


@pytest.mark.parametrize("changes", [
    {"instance_id": "source-instance-uuid"},
    {"allowlisted_instance_id": "other"},
    {"isolated": False},
    {"source_instance_id": "restore-instance-uuid"},
])
def test_restore_rejects_wrong_or_origin_target(tmp_path, changes):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    wrong = target(**changes)
    confirmation = restore.confirmation(wrong, backup, manifest["sha256"])
    with pytest.raises(RestoreError, match="target"):
        restore.restore(backup, wrong, confirmation=confirmation,
                        services_stopped=True)


def test_restore_rejects_services_active_and_bad_credentials(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root, Preflight(worker_active=True))
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreError, match="preflight"):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)
    restore = make_restore(tmp_path, root, Preflight(credential_valid=False))
    with pytest.raises(RestoreError, match="preflight"):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)


def test_restore_emits_durable_isolated_evidence_and_safe_arguments(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    runner = Runner()
    restore = make_restore(tmp_path, root, runner=runner)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    result = restore.restore(backup, target(), confirmation=confirmation,
                             services_stopped=True)
    assert result["status"] == "completed"
    assert result["processing_enabled"] is False
    assert json.loads((tmp_path / "restore-evidence.json").read_text())["status"] == "completed"
    args = runner.args
    assert args["config"] and b"secret" in args["config"]
    assert args["config"] == ("uri: " + json.dumps(target().uri) + "\n").encode()
    assert args["namespaces"] == (
        "processed_pdfs.processed_pdfs", "processed_pdfs.fs.files",
        "processed_pdfs.fs.chunks",
    )


def test_restore_interruption_is_partial_and_does_not_enable_processing(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root, runner=Runner(failure=KeyboardInterrupt()))
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreInterrupted):
        restore.restore(backup, target(), confirmation=confirmation,
                       services_stopped=True)
    evidence = json.loads((tmp_path / "restore-evidence.json").read_text())
    assert evidence["status"] == "interrupted"
    assert evidence["processing_enabled"] is False


def test_restore_never_uses_drop_or_gzip_and_rejects_wrong_tool_version(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    runner = Runner(version="100.10.0")
    restore = make_restore(tmp_path, root, runner=runner)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreError, match="version"):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)
    assert runner.args is None


def test_restore_acquires_lock_before_backup_validation_and_preflight(tmp_path, monkeypatch):
    root, backup, manifest = setup_backup(tmp_path)
    events = []
    restore = make_restore(tmp_path, root)
    original = restore._backup
    restore._backup = lambda path: (events.append("backup"), original(path))[1]
    restore.preflight.inspect = lambda target: (events.append("preflight"), Preflight().result)[1]
    from src.maintenance import backup_restore as module
    real_lock = module.FileOperatorLock
    class Lock(real_lock):
        def acquire(self):
            events.append("lock")
            return super().acquire()
        def release(self):
            events.append("release")
            return super().release()
    monkeypatch.setattr(module, "FileOperatorLock", Lock)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    restore.restore(backup, target(), confirmation=confirmation, services_stopped=True)
    assert events.index("lock") < events.index("backup") < events.index("preflight")
    assert events[-1] == "release"


def test_runner_builds_only_exact_includes_and_protected_config(tmp_path, monkeypatch):
    archive = tmp_path / "a.archive"
    archive.write_bytes(b"archive")
    calls = []
    class FakeProcess:
        returncode = 0
        def communicate(self, timeout):
            return b"", b""
    def fake_popen(command, **kwargs):
        calls.append((command, kwargs))
        config_path = Path(command[command.index("--config") + 1])
        if os.name != "nt":
            assert config_path.stat().st_mode & 0o777 == 0o644
            assert config_path.parent.stat().st_mode & 0o777 == 0o700
        assert b"restore:secret" in config_path.read_bytes()
        return FakeProcess()
    monkeypatch.setattr("src.maintenance.backup_restore.subprocess.Popen", fake_popen)
    runner = SubprocessMongoRestoreRunner()
    runner.restore(config=b'uri: "mongodb://restore:secret@isolated"\n',
                   archive=archive, database="processed_pdfs",
                   namespaces=("processed_pdfs.processed_pdfs",
                               "processed_pdfs.fs.files", "processed_pdfs.fs.chunks"),
                   timeout=20)
    command = calls[0][0]
    assert command.count("--nsInclude") == 3
    assert f"--archive={archive}" in command
    assert "--archive" not in command
    assert "--stopOnError" in command
    assert "--nsFrom" not in command and "--nsTo" not in command
    assert "--drop" not in command and "--gzip" not in command


def test_runner_maps_source_namespaces_to_allowlisted_target_database(tmp_path, monkeypatch):
    archive = tmp_path / "backup.archive"
    archive.write_bytes(b"archive")
    calls = []

    class FakeProcess:
        returncode = 0
        def communicate(self, timeout):
            return b"", b""

    def fake_popen(command, **_kwargs):
        calls.append(command)
        return FakeProcess()

    monkeypatch.setattr("src.maintenance.backup_restore.subprocess.Popen", fake_popen)
    SubprocessMongoRestoreRunner().restore(
        config=b'uri: "mongodb://restore:secret@target:27017/stage6_restore"\n',
        archive=archive, database="stage6_restore",
        namespaces=("processed_pdfs.processed_pdfs", "processed_pdfs.fs.files",
                    "processed_pdfs.fs.chunks"),
        timeout=10,
    )
    command = calls[0]
    assert command.count("--nsInclude") == 3
    assert command[command.index("--nsFrom") + 1] == "processed_pdfs.*"
    assert command[command.index("--nsTo") + 1] == "stage6_restore.*"
    assert "--drop" not in command and "--gzip" not in command


def test_restore_rejects_database_not_in_explicit_allowlist(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    invalid = target(database="stage6_restore")
    confirmation = restore.confirmation(invalid, backup, manifest["sha256"])
    with pytest.raises(RestoreError, match="target"):
        restore.restore(backup, invalid, confirmation=confirmation,
                        services_stopped=True)


@pytest.mark.parametrize("failure_point", ["journal_create", "journal_append", "bind_context"])
def test_restore_releases_lock_if_journal_initialization_fails(
    tmp_path, monkeypatch, failure_point,
):
    from src.maintenance import backup_restore as module
    from src.maintenance.offline_maintenance import DurableJournal, FileOperatorLock

    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    if failure_point == "journal_create":
        def fail_create(*_args, **_kwargs):
            raise OSError("journal create failed")
        monkeypatch.setattr(module, "DurableJournal", fail_create)
    elif failure_point == "journal_append":
        class BrokenJournal(DurableJournal):
            def append(self, *_args, **_kwargs):
                raise OSError("journal append failed")
        monkeypatch.setattr(module, "DurableJournal", BrokenJournal)
    else:
        def fail_bind(*_args, **_kwargs):
            raise OSError("context bind failed")
        monkeypatch.setattr(FileOperatorLock, "bind_recovery_context", fail_bind)

    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(OSError):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)

    probe = FileOperatorLock(tmp_path / "restore.lock")
    probe.acquire()
    probe.release()


def test_lab_mongorestore_wrapper_uses_target_network_and_readonly_mounts(tmp_path):
    from tests.test_backup_restore_docker_lab import _write_tools_wrapper

    wrapper = tmp_path / "mongorestore-wrapper"
    _write_tools_wrapper(
        wrapper, target_network="restore-target-net",
        project="restore-test", runner_name="restore-runner",
    )
    contents = wrapper.read_text(encoding="utf-8")
    assert "--network restore-target-net" in contents
    assert "--network host" not in contents
    assert "restore-target-net" in contents
    assert "readonly" in contents
    assert "--label com.pdfcrud.restore-lab=restore-test" in contents
    assert '--archive=*)' in contents
    assert 'args+=(--archive=/lab/restore.archive)' in contents


@pytest.mark.skipif(os.name == "nt", reason="shell wrapper integration is POSIX-only")
def test_lab_wrapper_forwards_archive_equals_as_one_effective_argument(tmp_path):
    import subprocess
    from tests.test_backup_restore_docker_lab import _write_tools_wrapper

    binary_dir = tmp_path / "bin"
    binary_dir.mkdir()
    capture = tmp_path / "docker-argv.txt"
    docker = binary_dir / "docker"
    docker.write_text(
        """#!/usr/bin/env bash
printf '%s\\n' "$@" >> "$DOCKER_ARGV_CAPTURE"
case "$1" in
  create)
    for arg in "$@"; do
      if [[ "$arg" == type=bind,src=*,dst=/lab/restore.archive,readonly ]]; then
        src="${arg#type=bind,src=}"
        src="${src%,dst=/lab/restore.archive,readonly}"
        stat -c 'STAGED_ARCHIVE_OWNER_MODE=%u:%a' "$src" >> "$DOCKER_ARGV_CAPTURE"
        stat -c 'STAGED_ARCHIVE_DIR_MODE=%a' "$(dirname "$src")" >> "$DOCKER_ARGV_CAPTURE"
      fi
    done
    printf 'fake-container-id\\n' ;;
  inspect)
    if [[ "${2:-}" == "--format" ]]; then printf 'false\\n'; else exit 1; fi ;;
esac
""",
        encoding="utf-8",
    )
    docker.chmod(0o700)
    expected_archive_owner = 999
    if os.geteuid() != 0:
        expected_archive_owner = os.geteuid()
        fake_chown = binary_dir / "chown"
        fake_chown.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        fake_chown.chmod(0o700)
    wrapper = tmp_path / "mongorestore-wrapper"
    _write_tools_wrapper(
        wrapper, target_network="restore-target-net",
        project="restore-test", runner_name="restore-runner",
    )
    config = tmp_path / "restore.yaml"
    archive = tmp_path / "backup.archive"
    config.write_text("uri: mongodb://restore:secret@target\n", encoding="utf-8")
    archive.write_bytes(b"archive")
    env = {
        **os.environ,
        "PATH": str(binary_dir) + os.pathsep + os.environ.get("PATH", ""),
        "DOCKER_ARGV_CAPTURE": str(capture),
    }

    result = subprocess.run(
        [str(wrapper), "--config", str(config), f"--archive={archive}", "--dryRun"],
        capture_output=True, text=True, env=env, check=False,
    )

    assert result.returncode == 0, result.stderr
    argv = capture.read_text(encoding="utf-8").splitlines()
    command_at = argv.index("mongorestore")
    assert argv[command_at:command_at + 5] == [
        "mongorestore", "--config", "/lab/restore-config.yaml",
        "--archive=/lab/restore.archive", "--dryRun",
    ]
    assert f"STAGED_ARCHIVE_OWNER_MODE={expected_archive_owner}:400" in argv
    assert "STAGED_ARCHIVE_DIR_MODE=700" in argv


def test_lab_archive_verifier_preserves_only_sanitized_diagnostics(tmp_path, monkeypatch):
    from subprocess import CompletedProcess
    from tests.test_backup_restore_docker_lab import _LabArchiveVerifier

    uri = "mongodb://restore-user:diagnostic-secret@target:27017/stage6_restore"
    archive = tmp_path / "synthetic.archive"
    archive.write_bytes(b"synthetic")
    captured = {}

    def fake_run(command, **kwargs):
        captured["command"] = command
        captured["kwargs"] = kwargs
        return CompletedProcess(
            command, 17,
            stdout=f"stdout {uri} diagnostic-secret".encode(),
            stderr=f"stderr {uri} restore-user diagnostic-secret".encode(),
        )

    monkeypatch.setattr(
        "tests.test_backup_restore_docker_lab.subprocess.run", fake_run,
    )
    verifier = _LabArchiveVerifier(uri, "stage6_restore", "mongorestore-wrapper")
    assert verifier.verify(archive) is False
    assert verifier.last_result["returncode"] == 17
    assert "diagnostic-secret" not in verifier.last_result["stdout"]
    assert "diagnostic-secret" not in verifier.last_result["stderr"]
    assert "restore-user" not in verifier.last_result["stderr"]
    assert "mongodb://" not in verifier.last_result["stdout"]
    assert "mongodb://" not in verifier.last_result["stderr"]
    command = verifier.last_result["command"]
    assert f"--archive={archive}" in command
    assert "--archive" not in command
    assert command.count("--nsInclude") == 3
    assert command[command.index("--nsFrom") + 1] == "processed_pdfs.*"
    assert command[command.index("--nsTo") + 1] == "stage6_restore.*"
    assert captured["kwargs"]["capture_output"] is True


def test_network_readiness_retries_refused_mongo_connection(tmp_path, monkeypatch):
    from tests import test_backup_restore_docker_lab as lab

    attempts = []
    sleeps = []

    def probe(**kwargs):
        attempts.append(kwargs)
        if len(attempts) < 3:
            raise RuntimeError("connection refused")
        return "MONGO_NETWORK_READY"

    monkeypatch.setattr(lab, "_run_mongosh_client", probe)
    monkeypatch.setattr(lab.time, "sleep", sleeps.append)

    assert lab._wait_for_mongo_on_network(
        "target-mongo",
        network="target-internal",
        project="restore-test",
        state_dir=tmp_path,
        env={"DOCKER_HOST": "dedicated"},
        timeout=5,
    ) is None
    assert len(attempts) == 3
    assert sleeps == [1, 1]
    assert all(item["network"] == "target-internal" for item in attempts)
    assert "target-mongo:27017" in attempts[0]["script"]


def test_target_repr_hides_uri_and_preflight_binding_is_enforced(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    assert "secret" not in repr(target())
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    wrong_endpoint = make_restore(tmp_path, root, Preflight(endpoint="origin:27017"))
    with pytest.raises(RestoreError, match="preflight"):
        wrong_endpoint.restore(backup, target(), confirmation=confirmation,
                               services_stopped=True)


def test_manifest_and_destination_mongo_major_versions_must_match(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    restore = make_restore(tmp_path, root, Preflight(mongo_version="7.0.9"))
    with pytest.raises(RestoreError, match="MongoDB version"):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)


def test_ambiguous_runner_result_requires_recovery_and_persistent_lock(tmp_path):
    from src.maintenance.offline_maintenance import FileOperatorLock, ProtocolError
    root, backup, manifest = setup_backup(tmp_path)
    class Ambiguous(Runner):
        def restore(self, **kwargs):
            return "unknown"
    restore = make_restore(tmp_path, root, runner=Ambiguous())
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreInterrupted):
        restore.restore(backup, target(), confirmation=confirmation, services_stopped=True)
    assert json.loads((tmp_path / "restore-evidence.json").read_text())["status"] == "recovery_required"
    with pytest.raises(ProtocolError, match="recovery"):
        FileOperatorLock(tmp_path / "restore.lock").acquire()


def test_failed_final_evidence_keeps_exclusive_lock(tmp_path, monkeypatch):
    root, backup, manifest = setup_backup(tmp_path)
    restore = make_restore(tmp_path, root)
    original = restore._write_evidence
    writes = 0
    def fail_final(record):
        nonlocal writes
        writes += 1
        if writes == 2:
            raise OSError("secret=not-for-logs")
        return original(record)
    monkeypatch.setattr(restore, "_write_evidence", fail_final)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreInterrupted, match="evidence"):
        restore.restore(backup, target(), confirmation=confirmation, services_stopped=True)
    from src.maintenance.offline_maintenance import FileOperatorLock, ProtocolError
    with pytest.raises(ProtocolError, match="recovery"):
        FileOperatorLock(tmp_path / "restore.lock").acquire()


def test_uncertain_restore_with_evidence_failure_retains_lock_once(tmp_path, monkeypatch):
    from src.maintenance import backup_restore as module
    from src.maintenance.backup_restore import RestoreTerminationUnconfirmed
    from src.maintenance.offline_maintenance import FileOperatorLock

    root, backup, manifest = setup_backup(tmp_path)
    protected_config = tmp_path / "protected-restore.yaml"
    protected_config.write_text("protected", encoding="utf-8")
    runner = Runner(failure=RestoreTerminationUnconfirmed(
        config_path=str(protected_config), process_id=321,
    ))
    restore = make_restore(tmp_path, root, runner=runner)
    retained = []
    real_lock = FileOperatorLock

    class CountingLock(real_lock):
        def retain_for_recovery(self):
            retained.append(True)
            return super().retain_for_recovery()

    monkeypatch.setattr(module, "FileOperatorLock", CountingLock)
    write_evidence = restore._write_evidence
    writes = 0

    def fail_final_evidence(record):
        nonlocal writes
        writes += 1
        if writes == 2:
            raise OSError("final evidence unavailable")
        return write_evidence(record)

    monkeypatch.setattr(restore, "_write_evidence", fail_final_evidence)
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreInterrupted):
        restore.restore(backup, target(), confirmation=confirmation,
                        services_stopped=True)

    assert len(retained) == 1
    assert protected_config.exists()


def test_runner_timeout_is_uncertain_even_after_local_wrapper_exits(tmp_path, monkeypatch):
    from src.maintenance.backup_restore import RestoreTerminationUnconfirmed
    archive = tmp_path / "a.archive"
    archive.write_bytes(b"archive")
    class Process:
        returncode = None
        def communicate(self, timeout):
            raise __import__("subprocess").TimeoutExpired("mongorestore", timeout)
        def terminate(self):
            self.terminated = True
        def wait(self, timeout=None):
            self.returncode = 0
            return 0
    process = Process()
    monkeypatch.setattr("src.maintenance.backup_restore.subprocess.Popen", lambda *_a, **_k: process)
    runner = SubprocessMongoRestoreRunner()
    with pytest.raises(RestoreTerminationUnconfirmed) as raised:
        runner.restore(config=b'uri: "mongodb://restore:secret@isolated"\n',
                       archive=archive, database="processed_pdfs",
                       namespaces=("processed_pdfs.fs.files",), timeout=0.01)
    assert process.terminated
    assert Path(raised.value.config_path).exists()
    Path(raised.value.config_path).unlink()


def test_unexpected_communicate_exception_preserves_config_for_recovery(
    tmp_path, monkeypatch,
):
    from src.maintenance.backup_restore import RestoreTerminationUnconfirmed
    archive = tmp_path / "a.archive"
    archive.write_bytes(b"archive")

    class Process:
        returncode = None
        def communicate(self, timeout):
            raise RuntimeError("unexpected communicate failure")
        def terminate(self):
            self.terminated = True
        def wait(self, timeout=None):
            self.returncode = 0
            return 0

    process = Process()
    monkeypatch.setattr(
        "src.maintenance.backup_restore.subprocess.Popen", lambda *_a, **_k: process,
    )
    with pytest.raises(RestoreTerminationUnconfirmed) as raised:
        SubprocessMongoRestoreRunner().restore(
            config=b'uri: "mongodb://restore:secret@isolated"\n',
            archive=archive, database="processed_pdfs",
            namespaces=("processed_pdfs.fs.files",), timeout=1,
        )
    assert process.terminated
    assert Path(raised.value.config_path).exists()
    Path(raised.value.config_path).unlink()


def test_runner_sanitizes_effective_uri_from_tool_diagnostic(tmp_path, monkeypatch):
    archive = tmp_path / "a.archive"
    archive.write_bytes(b"archive")
    secret_uri = "mongodb://restore:secret@isolated:27017/processed_pdfs"
    class Process:
        returncode = 2
        def communicate(self, timeout):
            return b"", f"failed {secret_uri}".encode()
    monkeypatch.setattr("src.maintenance.backup_restore.subprocess.Popen", lambda *_a, **_k: Process())
    runner = SubprocessMongoRestoreRunner()
    with pytest.raises(RestoreError) as raised:
        runner.restore(config=("uri: " + json.dumps(secret_uri) + "\n").encode(),
                       archive=archive, database="processed_pdfs",
                       namespaces=("processed_pdfs.fs.files",), timeout=1)
    assert "secret" not in str(raised.value)
    assert "mongodb://" not in str(raised.value)


def test_preflight_exception_does_not_expose_or_chain_target_uri(tmp_path):
    root, backup, manifest = setup_backup(tmp_path)
    class BrokenPreflight:
        def inspect(self, target):
            raise RuntimeError(f"cannot connect {target.uri}")
    restore = make_restore(tmp_path, root, BrokenPreflight())
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreError) as raised:
        restore.restore(backup, target(), confirmation=confirmation, services_stopped=True)
    assert "secret" not in str(raised.value)
    assert raised.value.__suppress_context__


@pytest.mark.parametrize(
    "failure", ["terminate", "kill_wait", "local_exit", "communicate_error"],
)
def test_unconfirmed_process_termination_persists_recovery_lock(tmp_path, monkeypatch, failure):
    from src.maintenance.offline_maintenance import FileOperatorLock, ProtocolError
    root, backup, manifest = setup_backup(tmp_path)
    class Process:
        returncode = None
        def communicate(self, timeout):
            if failure == "communicate_error":
                raise RuntimeError("communicate failed unexpectedly")
            raise __import__("subprocess").TimeoutExpired("mongorestore", timeout)
        def terminate(self):
            if failure in {"terminate", "kill_wait"}:
                raise OSError("could not terminate")
        def kill(self):
            raise OSError("could not kill")
        def wait(self, timeout=None):
            if failure in {"local_exit", "communicate_error"}:
                self.returncode = 0
                return 0
            raise __import__("subprocess").TimeoutExpired("mongorestore", timeout)
    monkeypatch.setattr(
        "src.maintenance.backup_restore.subprocess.Popen", lambda *_a, **_k: Process()
    )
    class RealRunner(SubprocessMongoRestoreRunner):
        def version(self, *, timeout):
            return "100.20.1"
    restore = make_restore(tmp_path, root, runner=RealRunner())
    confirmation = restore.confirmation(target(), backup, manifest["sha256"])
    with pytest.raises(RestoreInterrupted):
        restore.restore(backup, target(), confirmation=confirmation, services_stopped=True)
    lock_bytes = (tmp_path / "restore.lock").read_bytes()
    assert b"recovery_required" in lock_bytes
    assert b"secret" not in lock_bytes
    evidence = json.loads((tmp_path / "restore-evidence.json").read_text())
    assert evidence["status"] == "recovery_required"
    assert Path(evidence["protected_config_path"]).exists()
    assert "secret" not in (tmp_path / "restore-evidence.json").read_text()
    Path(evidence["protected_config_path"]).unlink()
    second = FileOperatorLock(tmp_path / "restore.lock")
    with pytest.raises(ProtocolError, match="recovery"):
        second.acquire()
    FileOperatorLock.recover_explicitly(
        tmp_path / "restore.lock",
        tmp_path / "restore-evidence.json.journal.jsonl",
        operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
    )
    second.acquire()
    second.release()
