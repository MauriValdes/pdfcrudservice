from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

from src.maintenance.backup_restore import (
    DockerExecMongoRestoreRunner,
    IsolatedBackupRestore,
    RestoreError,
    RestoreTerminationUnconfirmed,
)
from src.maintenance.restore_runtime import (
    BackupRestoreWorkflow,
    RestorePreflightEvidence,
    RestoreContext,
    RestoreContextValidationFactory,
    _restore_recovery_pending,
)
from src.maintenance.restore_validation import RestoreValidationError
from src.maintenance.offline_maintenance import DurableJournal, Phase


def context():
    return RestoreContext(
        container_id="restore-context-id",
        mongo_container_id="target-mongo-id",
        network="restore-target-net",
        docker="docker",
    )


def docker_inspect_values():
    return {
        "restore-context-id": {
            "Id": "restore-context-id",
            "State": {"Running": True, "Pid": 3001},
            "NetworkSettings": {"Networks": {"restore-target-net": {"IPAddress": "10.0.0.2"}}},
            "HostConfig": {"NetworkMode": "restore-target-net"},
        },
        "target-mongo-id": {
            "Id": "target-mongo-id",
            "State": {"Running": True, "Pid": 3002},
            "NetworkSettings": {"Networks": {"restore-target-net": {"IPAddress": "10.0.0.2"}}},
            "HostConfig": {"NetworkMode": "restore-target-net", "PortBindings": {}},
        },
    }


def fake_docker_inspect(monkeypatch):
    values = docker_inspect_values()
    members = {"restore-context-id": {}, "target-mongo-id": {}}

    def run(command, **kwargs):
        if command[1:3] == ["network", "inspect"]:
            value = {
                "Name": "restore-target-net",
                "Internal": True,
                "Containers": {
                    "restore-context-id": {},
                    "target-mongo-id": {},
                },
            }
            return subprocess.CompletedProcess(command, 0, json.dumps([value]), "")
        if command[1] == "inspect":
            return subprocess.CompletedProcess(
                command, 0, json.dumps([values[command[-1]]]), "",
            )
        raise AssertionError(command)

    monkeypatch.setattr(subprocess, "run", run)
    return values, members


class FreshPreflight:
    def __init__(self, *, destination_empty=True):
        self.destination_empty = destination_empty

    def inspect(self, target):
        parsed_user = target.uri.split("://", 1)[1].split(":", 1)[0]
        return RestorePreflightEvidence(
            verified=True,
            simulated=False,
            observed_at=datetime.now(timezone.utc),
            details={
                "instance_id": target.instance_id,
                "database": target.database,
                "endpoint": "10.0.0.2:27017",
                "authenticated_user": parsed_user,
                "destination_empty": self.destination_empty,
                "isolated": True,
                "source_reachable": False,
                "api_active": False,
                "worker_active": False,
                "maintenance_active": False,
                "recovery_pending": False,
                "credential_valid": True,
                "restore_role_minimal": True,
                "mongo_version": "8.0.38",
            },
        )


def validation_factory(tmp_path, *, destination_empty=True):
    return {
        "evidence_path": tmp_path / "restore-evidence.json",
        "report_path": tmp_path / "validation.json",
        "audit_journal_path": tmp_path / "validation-audit.jsonl",
        "operator_lock_path": tmp_path / "restore.lock",
        "preflight_provider": FreshPreflight(destination_empty=destination_empty),
        "allowlist": {"target-id"},
        "read_only_uri": "mongodb://audit:readonly@10.0.0.2:27017/db?authSource=db",
        "read_only_role": "pdf_restore_readonly",
    }


def test_restore_recovery_pending_requires_matching_completed_durable_run(tmp_path):
    evidence_path = tmp_path / "restore-evidence.json"
    journal_path = evidence_path.with_suffix(".json.journal.jsonl")
    target = {
        "instance_id": "target-id",
        "database": "db",
        "backup": "published-backup",
        "backup_sha256": "a" * 64,
        "restore_run_id": "restore-run",
        "restore_lock_path": str((tmp_path / "restore.lock").resolve()),
        "processing_enabled": False,
    }
    evidence_path.write_text(json.dumps({
        "status": "completed",
        "target_instance_id": target["instance_id"],
        "database": target["database"],
        "backup": target["backup"],
        "sha256": target["backup_sha256"],
        "restore_run_id": target["restore_run_id"],
        "restore_lock_path": target["restore_lock_path"],
        "processing_enabled": False,
    }))
    journal = DurableJournal(journal_path)
    journal.append(
        "restore-run", Phase.PREFLIGHT, "run_started",
        operation="isolated_restore",
    )
    journal.append(
        "restore-run", Phase.PREFLIGHT, "restore_completed",
        target_instance_id="target-id",
        database="db",
        backup="published-backup",
        backup_sha256="a" * 64,
    )

    assert _restore_recovery_pending(evidence_path, target) is False
    assert _restore_recovery_pending(evidence_path, {**target, "backup_sha256": "b" * 64}) is True

    journal.append(
        "later-run", Phase.PREFLIGHT, "run_started",
        operation="isolated_restore",
    )
    assert _restore_recovery_pending(evidence_path, target) is True


def restore_component(tmp_path):
    restore = object.__new__(IsolatedBackupRestore)
    restore.evidence_path = tmp_path / "restore-evidence.json"
    restore.lock_path = tmp_path / "restore.lock"
    restore.restore_journal_path = restore.evidence_path.with_suffix(
        restore.evidence_path.suffix + ".journal.jsonl"
    )
    return restore


def test_docker_restore_runner_mounts_files_readonly_on_context_network(
    tmp_path, monkeypatch,
):
    values = docker_inspect_values()
    members = {"restore-context-id": {}, "target-mongo-id": {}}
    archive = tmp_path / "backup.archive"
    archive.write_bytes(b"archive")
    commands = []
    run_calls = []

    class Process:
        returncode = 0

        def communicate(self, timeout):
            return b"", b""

        def terminate(self):
            pass

        def wait(self, timeout=None):
            return 0

    def popen(command, **kwargs):
        commands.append(command)
        return Process()

    def run(command, **kwargs):
        run_calls.append(command)
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(command, 0, json.dumps([{
                "Name": "restore-target-net", "Internal": True,
                "Containers": dict(members),
            }]), "")
        if command[1] == "inspect":
            if command[-1] == "helper-container-id":
                return subprocess.CompletedProcess(command, 0, json.dumps([{
                    "Id": "helper-container-id",
                    "State": {"Running": False},
                    "NetworkSettings": {"Ports": {}},
                    "HostConfig": {
                        "NetworkMode": "container:restore-context-id",
                        "PortBindings": {},
                    },
                }]), "")
            return subprocess.CompletedProcess(
                command, 0, json.dumps([values[command[-1]]]), "",
            )
        if command[1] == "create":
            return subprocess.CompletedProcess(command, 0, "helper-container-id\n", "")
        if command[1:3] == ["rm", "--force"]:
            return subprocess.CompletedProcess(command, 0, command[-1], "")
        raise AssertionError(command)

    monkeypatch.setattr(subprocess, "Popen", popen)
    monkeypatch.setattr(subprocess, "run", run)
    runner = DockerExecMongoRestoreRunner(
        context(), image="mongo:8.0.38",
    )
    assert runner.restore(
        config=b'uri: "mongodb://restore:secret@mongo:27017/db"\n',
        archive=archive,
        database="restore_db",
        namespaces=("source.processed_pdfs", "source.fs.files", "source.fs.chunks"),
        timeout=5,
    ) == "completed"

    create = next(command for command in run_calls if command[1] == "create")
    assert create[:3] == ["docker", "create", "--name"]
    assert create[create.index("--network") + 1] == "container:restore-context-id"
    assert create[create.index("--nsFrom") + 1] == "source.*"
    assert create[create.index("--nsTo") + 1] == "restore_db.*"
    mounts = [arg for arg in create if arg.startswith("type=bind,")]
    assert len(mounts) == 2
    assert all(arg.endswith(",readonly") for arg in mounts)
    assert any("dst=/run/restore.archive,readonly" in arg for arg in mounts)
    assert any("dst=/run/restore.yaml,readonly" in arg for arg in mounts)
    assert "--publish" not in create and "-p" not in create
    assert "--stopOnError" in create


def test_docker_restore_runner_checks_pinned_tools_inside_restore_context(
    monkeypatch,
):
    values = docker_inspect_values()
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(command, 0, json.dumps([{
                "Name": "restore-target-net", "Internal": True,
                "Containers": {
                    "restore-context-id": {}, "target-mongo-id": {},
                },
            }]), "")
        if command[1] == "inspect":
            return subprocess.CompletedProcess(
                command, 0, json.dumps([values[command[-1]]]), "",
            )
        if command[1] == "run":
            return subprocess.CompletedProcess(
                command, 0, "mongorestore version: 100.20.1\n", "",
            )
        raise AssertionError(command)

    monkeypatch.setattr(subprocess, "run", run)
    runner = DockerExecMongoRestoreRunner(
        context(), image="mongo:8.0.38",
    )
    assert runner.version(timeout=10) == "100.20.1"
    version_call = next(command for command in calls if command[1] == "run")
    assert "--pull=never" in version_call
    assert version_call[version_call.index("--network") + 1] == (
        "container:restore-context-id"
    )
    assert version_call[-3:] == ["mongo:8.0.38", "mongorestore", "--version"]
    assert "docker.sock" not in " ".join(version_call)


def test_docker_restore_rejects_context_or_mongo_outside_exact_private_network(
    monkeypatch,
):
    values, _ = fake_docker_inspect(monkeypatch)
    values["restore-context-id"]["NetworkSettings"]["Networks"] = {
        "restore-target-net": {},
        "other": {},
    }
    with pytest.raises(RestoreError, match="context"):
        DockerExecMongoRestoreRunner(context(), image="mongo:8.0.38").context.inspect()


@pytest.mark.parametrize("unsafe", ["privileged", "docker_socket"])
def test_restore_context_rejects_privilege_or_docker_socket_mount(
    monkeypatch, unsafe,
):
    values, _ = fake_docker_inspect(monkeypatch)
    if unsafe == "privileged":
        values["restore-context-id"]["HostConfig"]["Privileged"] = True
    else:
        values["restore-context-id"]["Mounts"] = [{
            "Source": "/run/docker-stage6/docker.sock",
            "Destination": "/run/docker-stage6/docker.sock",
            "Mode": "rw",
        }]
    with pytest.raises(RestoreError, match="privileged|socket"):
        context().inspect()


def test_restore_runner_timeout_is_ambiguous_and_cleans_helper(
    tmp_path, monkeypatch,
):
    values = docker_inspect_values()
    members = {"restore-context-id": {}, "target-mongo-id": {}}
    archive = tmp_path / "backup.archive"
    archive.write_bytes(b"archive")
    calls = []

    class Process:
        returncode = None

        def communicate(self, timeout):
            raise subprocess.TimeoutExpired("docker start", timeout)

        def terminate(self):
            calls.append(["terminate"])

        def wait(self, timeout=None):
            self.returncode = 0
            return 0

    def popen(command, **kwargs):
        calls.append(command)
        return Process()

    def run(command, **kwargs):
        calls.append(command)
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(
                command, 0, json.dumps([{
                    "Name": "restore-target-net", "Internal": True,
                    "Containers": dict(members),
                }]), "",
            )
        if command[1] == "inspect":
            if command[-1] == "helper-container-id":
                return subprocess.CompletedProcess(command, 0, json.dumps([{
                    "Id": "helper-container-id",
                    "State": {"Running": False},
                    "NetworkSettings": {"Ports": {}},
                    "HostConfig": {
                        "NetworkMode": "container:restore-context-id",
                        "PortBindings": {},
                    },
                }]), "")
            return subprocess.CompletedProcess(
                command, 0, json.dumps([values[command[-1]]]), "",
            )
        if command[1] == "create":
            return subprocess.CompletedProcess(command, 0, "helper-container-id\n", "")
        if command[1:3] == ["rm", "--force"]:
            return subprocess.CompletedProcess(command, 0, command[-1], "")
        raise AssertionError(command)

    monkeypatch.setattr(subprocess, "Popen", popen)
    monkeypatch.setattr(subprocess, "run", run)
    runner = DockerExecMongoRestoreRunner(context(), image="mongo:8.0.38")
    with pytest.raises(RestoreTerminationUnconfirmed):
        runner.restore(
            config=b'uri: "mongodb://restore:secret@mongo:27017/db"\n',
            archive=archive,
            database="restore_db",
            namespaces=("source.fs.files",),
            timeout=0.01,
        )
    assert any(command[:3] == ["docker", "rm", "--force"] for command in calls)


def test_restore_runner_retains_private_config_when_helper_cleanup_is_unconfirmed(
    tmp_path, monkeypatch,
):
    values = docker_inspect_values()
    archive = tmp_path / "backup.archive"
    archive.write_bytes(b"archive")

    class Process:
        returncode = None

        def communicate(self, timeout):
            raise subprocess.TimeoutExpired("docker start", timeout)

        def terminate(self):
            pass

        def wait(self, timeout=None):
            self.returncode = 0
            return 0

    def run(command, **kwargs):
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(command, 0, json.dumps([{
                "Name": "restore-target-net", "Internal": True,
                "Containers": {"restore-context-id": {}, "target-mongo-id": {}},
            }]), "")
        if command[1] == "inspect":
            if command[-1] == "helper-container-id":
                return subprocess.CompletedProcess(command, 0, json.dumps([{
                    "Id": "helper-container-id", "State": {"Running": True},
                    "NetworkSettings": {"Ports": {}},
                    "HostConfig": {
                        "NetworkMode": "container:restore-context-id",
                        "PortBindings": {},
                    },
                }]), "")
            return subprocess.CompletedProcess(command, 0, json.dumps([values[command[-1]]]), "")
        if command[1] == "create":
            return subprocess.CompletedProcess(command, 0, "helper-container-id\n", "")
        if command[1:3] == ["rm", "--force"]:
            return subprocess.CompletedProcess(command, 1, "", "cleanup unconfirmed")
        raise AssertionError(command)

    monkeypatch.setattr(subprocess, "Popen", lambda *_args, **_kwargs: Process())
    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(RestoreTerminationUnconfirmed) as raised:
        DockerExecMongoRestoreRunner(context(), image="mongo:8.0.38").restore(
            config=b'uri: "mongodb://restore:secret@mongo:27017/db"\n',
            archive=archive,
            database="restore_db",
            namespaces=("source.fs.files",),
            timeout=0.01,
        )
    protected_config = Path(raised.value.config_path)
    assert protected_config.exists()
    if os.name == "posix":
        assert protected_config.stat().st_mode & 0o777 == 0o600
    protected_config.unlink()
    protected_config.parent.rmdir()


def test_restore_context_validator_factory_runs_action_inside_network_namespace(
    tmp_path, monkeypatch,
):
    fake_docker_inspect(monkeypatch)
    calls = []
    _, members = fake_docker_inspect(monkeypatch)

    class Child:
        pid = 5001
        returncode = 0

        async def communicate(self, input=None):
            calls.append((command, {"input": input}))
            return (
                b'RESTORE_VALIDATION_RESULT={"result":"complete","processing_enabled":false}\n',
                b"",
            )

        async def wait(self):
            return 0

    def inspect_run(command, **kwargs):
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(
                command, 0,
                json.dumps([{
                    "Name": "restore-target-net", "Internal": True,
                    "Containers": members,
                }]), "",
            )
        if command[1] == "inspect":
            return subprocess.CompletedProcess(
                command, 0, json.dumps([docker_inspect_values()[command[-1]]]), "",
            )
        raise AssertionError(command)

    command = None
    async def create_subprocess(*args, **kwargs):
        nonlocal command
        command = list(args)
        return Child()

    monkeypatch.setattr(subprocess, "run", inspect_run)
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.os.readlink",
        lambda _path: "net:[restore-context]",
    )
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.asyncio.create_subprocess_exec",
        create_subprocess,
    )
    factory = RestoreContextValidationFactory(
        context(),
        python="/venv/bin/python",
        repository_root=tmp_path,
        operator_uid=1000,
        operator_gid=1000,
        **validation_factory(tmp_path),
    )
    target = {
        "uri": "mongodb://restore:secret@10.0.0.2:27017/db",
        "instance_id": "target-id",
        "database": "db",
        "source_instance_id": "source-id",
        "backup": "published-backup",
        "backup_sha256": "a" * 64,
        "restore_run_id": "restore-run",
        "restore_lock_path": str(tmp_path / "restore.lock"),
        "processing_enabled": False,
    }
    validator = factory(target=target)
    report = __import__("asyncio").run(validator.validate())

    command, kwargs = calls[-1]
    assert command[:4] == ["nsenter", "--target", "3001", "--net"]
    assert "setpriv" in command
    assert "--clear-groups" in command
    assert "src.maintenance.restore_validation_context" in command
    assert kwargs["input"]
    payload = json.loads(kwargs["input"])
    assert payload["target"] == {
        **target,
        "uri": validation_factory(tmp_path)["read_only_uri"],
    }
    assert payload["action"] == "validate"
    assert payload["context"]["evidence_path"] == str((tmp_path / "restore-evidence.json").resolve())
    assert payload["context"]["report_path"] == str((tmp_path / "validation.json").resolve())
    assert payload["context"]["audit_journal_path"] == str((tmp_path / "validation-audit.jsonl").resolve())
    assert payload["context"]["operator_lock_path"] == str((tmp_path / "restore.lock").resolve())
    assert report == {"result": "complete", "processing_enabled": False}


def test_restore_context_factory_refuses_root_or_docker_socket_access(monkeypatch, tmp_path):
    fake_docker_inspect(monkeypatch)
    with pytest.raises(ValueError, match="non-root"):
        RestoreContextValidationFactory(
            context(), python="python", repository_root=Path("."),
            operator_uid=0, operator_gid=0,
            **validation_factory(tmp_path),
        )


def test_restore_context_factory_refuses_a_different_lock_path(tmp_path, monkeypatch):
    fake_docker_inspect(monkeypatch)
    factory = RestoreContextValidationFactory(
        context(), python="python", repository_root=tmp_path,
        operator_uid=1000, operator_gid=1000,
        **validation_factory(tmp_path),
    )
    target = {
        "uri": "mongodb://restore:secret@10.0.0.2:27017/db",
        "instance_id": "target-id", "database": "db",
        "source_instance_id": "source-id", "backup": "b",
        "backup_sha256": "a" * 64, "restore_run_id": "restore-run",
        "restore_lock_path": str(tmp_path / "different.lock"),
        "processing_enabled": False,
    }
    with pytest.raises(RestoreValidationError, match="not bound"):
        factory(target=target)


def test_restore_context_validation_timeout_kills_child_and_reports_ambiguity(
    tmp_path, monkeypatch,
):
    _, members = fake_docker_inspect(monkeypatch)
    events = []

    class Child:
        pid = 5001
        returncode = -9

        async def communicate(self, input=None):
            await __import__("asyncio").Future()

        async def wait(self):
            events.append("wait")
            return self.returncode

        def kill(self):
            events.append(("kill", self.pid))

    def inspect_run(command, **kwargs):
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(command, 0, json.dumps([{
                "Name": "restore-target-net", "Internal": True,
                "Containers": members,
            }]), "")
        return subprocess.CompletedProcess(
            command, 0, json.dumps([docker_inspect_values()[command[-1]]]), "",
        )

    async def create_subprocess(*_args, **_kwargs):
        return Child()

    monkeypatch.setattr(subprocess, "run", inspect_run)
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.os.readlink",
        lambda _path: "net:[restore-context]",
    )
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.asyncio.create_subprocess_exec",
        create_subprocess,
    )
    factory = RestoreContextValidationFactory(
        context(), python="python", repository_root=tmp_path,
        operator_uid=1000, operator_gid=1000,
        timeout_seconds=0.01,
        **validation_factory(tmp_path),
    )
    target = {
        "uri": "mongodb://restore:secret@10.0.0.2:27017/db",
        "instance_id": "target-id", "database": "db",
        "source_instance_id": "source-id", "backup": "b",
        "backup_sha256": "a" * 64, "restore_run_id": "restore-run",
        "restore_lock_path": str(tmp_path / "restore.lock"),
        "processing_enabled": False,
    }
    with pytest.raises(RestoreValidationError, match="cancelled or timed out"):
        __import__("asyncio").run(factory(target=target).validate())
    assert ("kill", 5001) in events
    assert events[-1] == "wait"


def test_restore_workflow_refuses_independent_validation_evidence_or_lock(
    tmp_path, monkeypatch,
):
    fake_docker_inspect(monkeypatch)
    options = validation_factory(tmp_path)
    options["evidence_path"] = tmp_path / "independent-evidence.json"
    factory = RestoreContextValidationFactory(
        context(), python="python", repository_root=tmp_path,
        operator_uid=1000, operator_gid=1000, **options,
    )
    with pytest.raises(ValueError, match="share the restore evidence"):
        BackupRestoreWorkflow(
            restore=restore_component(tmp_path),
            validator_factory=factory,
        )


@pytest.mark.parametrize(
    "failure", ["stale", "simulated", "wrong_identity", "recovery_pending"]
)
def test_restore_context_factory_fails_closed_on_stale_or_incompatible_preflight(
    tmp_path, monkeypatch, failure,
):
    _, members = fake_docker_inspect(monkeypatch)
    calls = []

    class InvalidPreflight(FreshPreflight):
        def inspect(self, target):
            evidence = super().inspect(target)
            if failure == "stale":
                return RestorePreflightEvidence(
                    evidence.verified,
                    evidence.simulated,
                    datetime.fromtimestamp(1, timezone.utc),
                    evidence.details,
                )
            if failure == "simulated":
                return RestorePreflightEvidence(
                    evidence.verified,
                    True,
                    evidence.observed_at,
                    evidence.details,
                )
            details = dict(evidence.details)
            if failure == "wrong_identity":
                details["instance_id"] = "different-target"
            else:
                details["recovery_pending"] = True
            return RestorePreflightEvidence(
                evidence.verified,
                evidence.simulated,
                evidence.observed_at,
                details,
            )

    async def should_not_launch(*_args, **_kwargs):
        calls.append("launched")
        raise AssertionError("invalid preflight must fail before validation starts")

    monkeypatch.setattr(
        "src.maintenance.restore_runtime.asyncio.create_subprocess_exec",
        should_not_launch,
    )
    options = validation_factory(tmp_path)
    options["preflight_provider"] = InvalidPreflight()
    factory = RestoreContextValidationFactory(
        context(), python="python", repository_root=tmp_path,
        operator_uid=1000, operator_gid=1000, **options,
    )
    target = {
        "uri": "mongodb://restore:secret@10.0.0.2:27017/db",
        "instance_id": "target-id", "database": "db",
        "source_instance_id": "source-id", "backup": "b",
        "backup_sha256": "a" * 64, "restore_run_id": "restore-run",
        "restore_lock_path": str(tmp_path / "restore.lock"),
        "processing_enabled": False,
    }
    with pytest.raises(RestoreValidationError, match="preflight"):
        __import__("asyncio").run(factory(target=target).validate())
    assert calls == []


@pytest.mark.parametrize("destination_empty", [True, False])
def test_validation_proxy_keeps_validate_and_approve_in_same_context(
    tmp_path, monkeypatch, destination_empty,
):
    _, members = fake_docker_inspect(monkeypatch)
    actions = []

    class Child:
        pid = 5001
        returncode = 0

        async def communicate(self, input=None):
            payload = json.loads(input)
            actions.append(payload["action"])
            output = (
                {"result": "complete", "eligible_for_approval": True,
                 "validation_id": "validation-1", "processing_enabled": False}
                if payload["action"] == "validate"
                else {"status": "approved_for_manual_resume",
                      "validation_id": "validation-1", "processing_enabled": False}
            )
            return (
                ("RESTORE_VALIDATION_RESULT=" + json.dumps(output) + "\n").encode(),
                b"",
            )

        async def wait(self):
            return 0

    def inspect_run(command, **kwargs):
        if command[1:3] == ["network", "inspect"]:
            return subprocess.CompletedProcess(
                command, 0,
                json.dumps([{
                    "Name": "restore-target-net", "Internal": True,
                    "Containers": members,
                }]), "",
            )
        return subprocess.CompletedProcess(
            command, 0, json.dumps([docker_inspect_values()[command[-1]]]), "",
        )

    async def create_subprocess(*_args, **_kwargs):
        return Child()

    monkeypatch.setattr(subprocess, "run", inspect_run)
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.os.readlink",
        lambda _path: "net:[restore-context]",
    )
    monkeypatch.setattr(
        "src.maintenance.restore_runtime.asyncio.create_subprocess_exec",
        create_subprocess,
    )
    factory = RestoreContextValidationFactory(
        context(), python="/venv/bin/python", repository_root=tmp_path,
        operator_uid=1000, operator_gid=1000,
        **validation_factory(tmp_path, destination_empty=destination_empty),
    )
    target = {
        "uri": "mongodb://restore:secret@10.0.0.2:27017/db",
        "instance_id": "target-id", "database": "db",
        "source_instance_id": "source-id", "backup": "b",
        "backup_sha256": "a" * 64, "restore_run_id": "restore-run",
        "restore_lock_path": str(tmp_path / "restore.lock"),
        "processing_enabled": False,
    }
    workflow = BackupRestoreWorkflow(
        restore=restore_component(tmp_path),
        validator_factory=factory,
    )
    asyncio = __import__("asyncio")
    report = asyncio.run(workflow.validate(target=target))
    approved = asyncio.run(workflow.approve(
        target=target, validation_id="validation-1", confirmation="APPROVE ...",
    ))
    assert actions == ["validate", "approve"]
    assert report["processing_enabled"] is False
    assert approved["status"] == "approved_for_manual_resume"
    assert approved["processing_enabled"] is False
