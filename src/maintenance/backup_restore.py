"""Fail-closed restore of a verified backup into an explicitly isolated MongoDB.

This is the restore execution stage only; it deliberately does not validate
restored documents or enable processing (those belong to 6.15.2).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

from src.maintenance.backup_dump import (
    _EXPECTED_TOOLS_VERSION,
    _fsync_directory,
    _sanitize_diagnostic,
)
from src.maintenance.backup_scheduler import BackupScheduler
from src.maintenance.offline_maintenance import (
    DurableJournal,
    FileOperatorLock,
    Phase,
)

_NS = re.compile(r"^[A-Za-z0-9_-]+\.[A-Za-z0-9_.-]+$")


class RestoreError(RuntimeError):
    """Sanitized restore failure."""

    def __init__(self, message: str, *, evidence: dict | None = None):
        super().__init__(message)
        self.evidence = dict(evidence) if isinstance(evidence, dict) else None


def _restore_failure_evidence(
    *,
    stage: str,
    connection_uri: str,
    arguments: dict,
    exit_code: int | None = None,
    stderr: str | bytes | None = None,
    error_type: str | None = None,
) -> dict:
    raw = (
        stderr.encode("utf-8", errors="replace")
        if isinstance(stderr, str)
        else stderr
    )
    sanitized = _sanitize_diagnostic(raw[:4096], connection_uri) if raw else ""
    return {
        "schema_version": 1,
        "stage": stage,
        "exit_code": exit_code,
        "error_type": error_type,
        "stderr": sanitized or None,
        "arguments": arguments,
    }


class RestoreInterrupted(RestoreError):
    pass


class RestoreTerminationUnconfirmed(RestoreInterrupted):
    """mongorestore may still be running; persistent operator recovery is required."""

    def __init__(self, *, config_path: str | None, process_id: int | None):
        super().__init__(
            "mongorestore termination is unconfirmed; destination and operator lock require recovery"
        )
        self.config_path = config_path
        self.process_id = process_id


@dataclass(frozen=True)
class RestoreTarget:
    """Target identity is a provisioned instance UUID, not a host/db name."""

    uri: str = field(repr=False)
    database: str
    instance_id: str
    allowlisted_instance_id: str
    isolated: bool
    source_instance_id: str


class RestorePreflight(Protocol):
    def inspect(self, target: RestoreTarget) -> dict: ...


class RestoreRunner(Protocol):
    def version(self, *, timeout: float) -> str: ...
    def restore(self, *, config: bytes, archive: Path, database: str,
                namespaces: tuple[str, ...], timeout: float) -> str: ...


class SubprocessMongoRestoreRunner:
    """Invoke pinned mongorestore with a private, container-readable config."""

    def __init__(self, *, executable: str = "mongorestore",
                 tools_version: str = _EXPECTED_TOOLS_VERSION):
        self.executable = executable
        self.tools_version = tools_version

    def version(self, *, timeout: float) -> str:
        try:
            result = subprocess.run([self.executable, "--version"], capture_output=True,
                                    text=True, timeout=timeout, check=False)
        except (OSError, subprocess.SubprocessError) as error:
            raise RestoreError("mongorestore version check failed") from error
        match = re.search(r"mongorestore version:\s*([0-9.]+)", result.stdout or "")
        if result.returncode or not match:
            raise RestoreError("mongorestore is unavailable")
        return match.group(1)

    def restore(self, *, config: bytes, archive: Path, database: str,
                namespaces: tuple[str, ...], timeout: float) -> str:
        directory = Path(tempfile.mkdtemp(prefix="pdf-mongorestore-"))
        if os.name == "posix":
            directory.chmod(0o700)
        config_path = directory / "restore.yaml"
        config_mode = 0o644 if os.name == "posix" else 0o600
        fd = os.open(
            config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, config_mode,
        )
        name = str(config_path)
        keep_config = False
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(config)
                stream.flush()
                os.fsync(stream.fileno())
            uri_match = re.search(rb'(?m)^uri:\s*("(?:\\.|[^"])*"|\'[^\']*\')\s*$', config)
            if not uri_match:
                raise RestoreError("protected restore configuration is invalid")
            connection_uri = json.loads(uri_match.group(1)) if uri_match.group(1).startswith(b'"') else uri_match.group(1)[1:-1].decode()
            command = [self.executable, "--config", name, f"--archive={archive}",
                       "--stopOnError"]
            for namespace in namespaces:
                command.extend(["--nsInclude", namespace])
            source_databases = {namespace.split(".", 1)[0] for namespace in namespaces}
            if len(source_databases) != 1:
                raise RestoreError("restore namespaces span multiple source databases")
            source_database = next(iter(source_databases))
            if source_database != database:
                command.extend([
                    "--nsFrom", f"{source_database}.*",
                    "--nsTo", f"{database}.*",
                ])
            result = subprocess.Popen(command, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE)
            try:
                _, stderr = result.communicate(timeout=timeout)
            except BaseException:
                stopped = False
                try:
                    result.terminate()
                except BaseException:
                    pass
                try:
                    result.wait(timeout=3)
                    stopped = result.returncode is not None
                except BaseException:
                    stopped = result.returncode is not None
                if not stopped:
                    try:
                        result.kill()
                    except BaseException:
                        pass
                    try:
                        result.wait(timeout=3)
                        stopped = result.returncode is not None
                    except BaseException:
                        stopped = result.returncode is not None
                # A wrapper may have launched a process/container that outlives
                # this local process; local reaping cannot confirm remote stop.
                keep_config = True
                raise RestoreTerminationUnconfirmed(
                    config_path=name, process_id=getattr(result, "pid", None)
                ) from None
            if result.returncode is None:
                keep_config = True
                raise RestoreTerminationUnconfirmed(
                    config_path=name, process_id=getattr(result, "pid", None)
                )
            diagnostic = _sanitize_diagnostic((stderr or b"")[:4096], connection_uri)
            if result.returncode:
                source_database = next(iter(source_databases))
                arguments = {
                    "tool": Path(self.executable).name,
                    "stop_on_error": True,
                    "namespace_includes": list(namespaces),
                    "namespace_from": (
                        f"{source_database}.*"
                        if source_database != database
                        else None
                    ),
                    "namespace_to": (
                        f"{database}.*" if source_database != database else None
                    ),
                }
                raise RestoreError("mongorestore rejected the archive"
                                   + (f": {diagnostic}" if diagnostic else ""),
                                   evidence=_restore_failure_evidence(
                                       stage="mongorestore",
                                       connection_uri=connection_uri,
                                       arguments=arguments,
                                       exit_code=result.returncode,
                                       stderr=stderr or b"",
                                   ))
            return "completed"
        finally:
            if not keep_config:
                config_path.unlink(missing_ok=True)
                directory.rmdir()


class DockerExecMongoRestoreRunner:
    """Run mongorestore in a disposable client on the verified destination network.

    WSL owns Docker. The helper receives no Docker socket and binds the archive
    and private URI config read-only; it is attached only to RestoreContext's
    internal Mongo network.
    """

    def __init__(
        self,
        context,
        *,
        image: str = "mongo:8.0.38",
        expected_tools_version: str = _EXPECTED_TOOLS_VERSION,
        docker: str | None = None,
    ):
        from src.maintenance.restore_context import RestoreContext

        if not isinstance(context, RestoreContext):
            raise TypeError("context must be a verified RestoreContext")
        if not image or any(char.isspace() for char in image):
            raise ValueError("restore tools image is invalid")
        self.context = context
        self.image = image
        self.expected_tools_version = expected_tools_version
        self.docker = docker or context.docker

    def version(self, *, timeout: float) -> str:
        self.context.inspect()
        try:
            result = subprocess.run(
                [
                    self.docker, "run", "--pull=never", "--rm", "--network",
                    f"container:{self.context.container_id}",
                    self.image, "mongorestore", "--version",
                ],
                capture_output=True, text=True, timeout=timeout, check=False,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise RestoreError("mongorestore version check failed in restore context") from error
        match = re.search(r"mongorestore version:\s*([0-9.]+)", result.stdout or "")
        if result.returncode or not match:
            raise RestoreError("mongorestore is unavailable in restore context")
        version = match.group(1)
        if version != self.expected_tools_version:
            raise RestoreError("mongorestore version is not approved")
        return version

    def restore(
        self,
        *,
        config: bytes,
        archive: Path,
        database: str,
        namespaces: tuple[str, ...],
        timeout: float,
    ) -> str:
        if not isinstance(config, bytes) or not config:
            raise RestoreError("protected restore configuration is invalid")
        original_archive = Path(archive)
        info = original_archive.lstat()
        if original_archive.is_symlink() or not stat.S_ISREG(info.st_mode):
            raise RestoreError("restore archive is not a regular file")
        archive = original_archive.resolve(strict=True)
        if any(char in str(archive) for char in ",\r\n\x00"):
            raise RestoreError("restore archive path is not mountable")
        source_databases = {namespace.split(".", 1)[0] for namespace in namespaces}
        if len(source_databases) != 1:
            raise RestoreError("restore namespaces span multiple source databases")
        source_database = next(iter(source_databases))
        if (
            not isinstance(database, str)
            or not re.fullmatch(r"^[A-Za-z0-9_-]+$", database)
            or not namespaces
            or any(not _NS.fullmatch(namespace) for namespace in namespaces)
        ):
            raise RestoreError("restore namespaces are invalid")
        if any(namespace.split(".", 1)[0] != source_database for namespace in namespaces):
            raise RestoreError("restore namespaces span multiple source databases")

        self.context.inspect()
        directory = Path(tempfile.mkdtemp(prefix="pdf-mongorestore-context-"))
        keep_config = False
        config_path = directory / "restore.yaml"
        helper_id: str | None = None
        try:
            if os.name == "posix":
                directory.chmod(0o700)
            descriptor = os.open(
                config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600 if os.name == "posix" else 0o600,
            )
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(config)
                stream.flush()
                os.fsync(stream.fileno())

            uri_match = re.search(
                rb'(?m)^uri:\s*("(?:\\.|[^"])*"|\'[^\']*\')\s*$',
                config,
            )
            if not uri_match:
                raise RestoreError("protected restore configuration is invalid")
            connection_uri = (
                json.loads(uri_match.group(1))
                if uri_match.group(1).startswith(b'"')
                else uri_match.group(1)[1:-1].decode()
            )

            helper_name = f"pdf-mongorestore-{uuid.uuid4().hex}"
            command = [
                self.docker, "create", "--name", helper_name,
                "--network", f"container:{self.context.container_id}",
                "--label",
                f"com.pdfcrud.restore-context={self.context.container_id}",
                "--mount",
                f"type=bind,src={config_path.resolve()},dst=/run/restore.yaml,readonly",
                "--mount",
                f"type=bind,src={archive},dst=/run/restore.archive,readonly",
                # Bind-mounted private inputs are owned by the operator. Run
                # as that non-root identity so mongorestore can read mode-0600
                # config/archive files without widening their permissions.
                "--user", (
                    f"{os.getuid()}:{os.getgid()}"
                    if os.name == "posix"
                    else "0:0"
                ), "--pull=never",
                self.image, "mongorestore",
                "--config", "/run/restore.yaml",
                "--archive=/run/restore.archive",
                "--stopOnError",
            ]
            for namespace in namespaces:
                command.extend(["--nsInclude", namespace])
            if source_database != database:
                command.extend([
                    "--nsFrom", f"{source_database}.*",
                    "--nsTo", f"{database}.*",
                ])
            try:
                created = subprocess.run(
                    command, capture_output=True, text=True, timeout=30, check=False,
                )
            except (OSError, subprocess.SubprocessError) as error:
                evidence = _restore_failure_evidence(
                    stage="docker_create",
                    connection_uri=connection_uri,
                    arguments={
                        "tool": "mongorestore",
                        "image": self.image,
                        "network_mode": "container:restore_context",
                        "helper_user": (
                            f"{os.getuid()}:{os.getgid()}"
                            if os.name == "posix"
                            else "0:0"
                        ),
                        "read_only_mounts": ["restore_config", "archive"],
                        "namespace_includes": list(namespaces),
                        "namespace_from": (
                            f"{source_database}.*"
                            if source_database != database
                            else None
                        ),
                        "namespace_to": (
                            f"{database}.*" if source_database != database else None
                        ),
                    },
                    error_type=type(error).__name__,
                )
                raise RestoreError(
                    "could not create isolated mongorestore client",
                    evidence=evidence,
                ) from None
            if created.returncode or not created.stdout.strip():
                raise RestoreError(
                    "could not create isolated mongorestore client",
                    evidence=_restore_failure_evidence(
                        stage="docker_create",
                        connection_uri=connection_uri,
                        arguments={
                            "tool": "mongorestore",
                            "image": self.image,
                            "network_mode": "container:restore_context",
                            "helper_user": (
                                f"{os.getuid()}:{os.getgid()}"
                                if os.name == "posix"
                                else "0:0"
                            ),
                            "read_only_mounts": ["restore_config", "archive"],
                            "namespace_includes": list(namespaces),
                            "namespace_from": (
                                f"{source_database}.*"
                                if source_database != database
                                else None
                            ),
                            "namespace_to": (
                                f"{database}.*" if source_database != database else None
                            ),
                        },
                        exit_code=created.returncode,
                        stderr=created.stderr or "",
                    ),
                )
            helper_id = created.stdout.strip()
            if any(char.isspace() for char in helper_id):
                raise RestoreError("Docker returned an ambiguous restore client identity")

            self.context.inspect()
            try:
                self.context.verify_helper(helper_id)
            except RestoreError as error:
                raise RestoreError(
                    str(error),
                    evidence=_restore_failure_evidence(
                        stage="helper_verify",
                        connection_uri=connection_uri,
                        arguments={
                            "tool": "mongorestore",
                            "image": self.image,
                            "network_mode": "container:restore_context",
                            "namespace_includes": list(namespaces),
                            "namespace_from": (
                                f"{source_database}.*"
                                if source_database != database
                                else None
                            ),
                            "namespace_to": (
                                f"{database}.*" if source_database != database else None
                            ),
                        },
                        error_type=type(error).__name__,
                    ),
                ) from None
            try:
                process = subprocess.Popen(
                    [self.docker, "start", "--attach", helper_id],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
            except OSError as error:
                raise RestoreError(
                    "could not start isolated mongorestore client",
                    evidence=_restore_failure_evidence(
                        stage="docker_start",
                        connection_uri=connection_uri,
                        arguments={
                            "tool": "mongorestore",
                            "image": self.image,
                            "network_mode": "container:restore_context",
                            "namespace_includes": list(namespaces),
                            "namespace_from": (
                                f"{source_database}.*"
                                if source_database != database
                                else None
                            ),
                            "namespace_to": (
                                f"{database}.*" if source_database != database else None
                            ),
                        },
                        error_type=type(error).__name__,
                    ),
                ) from None
            try:
                stdout, stderr = process.communicate(timeout=timeout)
            except BaseException:
                try:
                    process.terminate()
                except BaseException:
                    pass
                try:
                    process.wait(timeout=2)
                except BaseException:
                    pass
                removed = self._remove_helper(helper_id)
                if not removed:
                    keep_config = True
                    raise RestoreTerminationUnconfirmed(
                        config_path=str(config_path),
                        process_id=getattr(process, "pid", None),
                    ) from None
                helper_id = None
                raise RestoreTerminationUnconfirmed(
                    config_path=None, process_id=getattr(process, "pid", None),
                ) from None

            if process.returncode is None:
                removed = self._remove_helper(helper_id)
                keep_config = not removed
                if removed:
                    helper_id = None
                raise RestoreTerminationUnconfirmed(
                    config_path=str(config_path) if keep_config else None,
                    process_id=getattr(process, "pid", None),
                )
            diagnostic = _sanitize_diagnostic((stderr or b"")[:4096], connection_uri)
            if process.returncode:
                raise RestoreError(
                    "mongorestore rejected the archive"
                    + (f": {diagnostic}" if diagnostic else ""),
                    evidence=_restore_failure_evidence(
                        stage="mongorestore",
                        connection_uri=connection_uri,
                        arguments={
                            "tool": "mongorestore",
                            "image": self.image,
                            "network_mode": "container:restore_context",
                            "helper_user": (
                                f"{os.getuid()}:{os.getgid()}"
                                if os.name == "posix"
                                else "0:0"
                            ),
                            "read_only_mounts": ["restore_config", "archive"],
                            "stop_on_error": True,
                            "namespace_includes": list(namespaces),
                            "namespace_from": (
                                f"{source_database}.*"
                                if source_database != database
                                else None
                            ),
                            "namespace_to": (
                                f"{database}.*" if source_database != database else None
                            ),
                        },
                        exit_code=process.returncode,
                        stderr=stderr or b"",
                    ),
                )
            if not self._remove_helper(helper_id):
                keep_config = True
                raise RestoreTerminationUnconfirmed(
                    config_path=str(config_path), process_id=getattr(process, "pid", None),
                )
            helper_id = None
            return "completed"
        except RestoreTerminationUnconfirmed:
            raise
        except BaseException:
            if helper_id is not None:
                if not self._remove_helper(helper_id):
                    keep_config = True
                    raise RestoreTerminationUnconfirmed(
                        config_path=str(config_path), process_id=None,
                    ) from None
                helper_id = None
            raise
        finally:
            if helper_id is not None:
                if not self._remove_helper(helper_id):
                    keep_config = True
            if not keep_config:
                config_path.unlink(missing_ok=True)
                directory.rmdir()

    def _remove_helper(self, helper_id: str) -> bool:
        try:
            removed = subprocess.run(
                [self.docker, "rm", "--force", helper_id],
                capture_output=True, text=True, timeout=15, check=False,
            )
            if removed.returncode:
                return False
            self.context.inspect()
            return True
        except BaseException:
            return False


class IsolatedBackupRestore:
    def __init__(self, *, backup_root: str | Path, lock_path: str | Path,
                 evidence_path: str | Path, allowlist: set[str],
                 database_allowlist: set[str],
                 preflight: RestorePreflight, runner: RestoreRunner,
                 expected_backup_database: str = "processed_pdfs",
                 timeout_seconds: float = 600, max_archive_bytes: int = 10 * 1024**3):
        if timeout_seconds <= 0 or max_archive_bytes <= 0:
            raise ValueError("restore limits must be positive")
        if (
            not isinstance(expected_backup_database, str)
            or not expected_backup_database.strip()
        ):
            raise ValueError("expected backup database must be explicit")
        self.backup_root = Path(backup_root).resolve()
        self.lock_path = Path(lock_path)
        self.evidence_path = Path(evidence_path)
        self.allowlist = frozenset(allowlist)
        self.database_allowlist = frozenset(database_allowlist)
        self.preflight = preflight
        self.runner = runner
        self.expected_backup_database = expected_backup_database
        self.timeout_seconds = timeout_seconds
        self.max_archive_bytes = max_archive_bytes
        self.restore_journal_path = self.evidence_path.with_suffix(
            self.evidence_path.suffix + ".journal.jsonl"
        )

    @staticmethod
    def confirmation(target: RestoreTarget, backup: Path, sha256: str) -> str:
        return f"RESTORE {target.instance_id}/{target.database} {backup.name} {sha256}"

    def _backup(self, path: str | Path):
        directory = Path(path)
        if directory.is_symlink() or directory.resolve().parent != self.backup_root:
            raise RestoreError("backup is outside the approved backup directory")
        try:
            BackupScheduler(
                directory.parent,
                self.lock_path,
                expected_database=self.expected_backup_database,
            )._valid_backup(directory)
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as error:
            raise RestoreError("backup manifest, size, checksum, or namespaces are invalid") from error
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        archive = directory / "archive.archive"
        info = archive.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > self.max_archive_bytes:
            raise RestoreError("archive type or size is not allowed")
        if manifest["tools_version"] != _EXPECTED_TOOLS_VERSION:
            raise RestoreError("backup tools version is incompatible")
        if not _NS.fullmatch(manifest["database"] + ".processed_pdfs"):
            raise RestoreError("backup namespace is invalid")
        return manifest, archive

    def restore(self, backup: str | Path, target: RestoreTarget, *,
                confirmation: str,
                services_stopped: bool) -> dict:
        lock = FileOperatorLock(self.lock_path)
        try:
            lock.acquire()
        except Exception as error:
            raise RestoreError("restore lock is unavailable") from error
        try:
            run_id = uuid.uuid4().hex
            journal = DurableJournal(self.restore_journal_path)
            journal.append(
                run_id, Phase.PREFLIGHT, "run_started",
                operation="isolated_restore",
            )
            lock.bind_recovery_context(self.restore_journal_path, run_id)
        except BaseException:
            lock.release()
            raise
        mutation_started = False
        preserve_lock = False
        record = None
        try:
            if not target.uri.startswith("mongodb://") or any(c in target.uri for c in "\r\n\x00"):
                raise RestoreError("restore target connection is invalid")
            if (not target.instance_id or target.instance_id not in self.allowlist
                    or target.allowlisted_instance_id != target.instance_id
                    or target.database not in self.database_allowlist
                    or not target.isolated or target.instance_id == target.source_instance_id):
                raise RestoreError("restore target is not an approved isolated instance")
            manifest, archive = self._backup(backup)
            expected = self.confirmation(target, Path(backup), manifest["sha256"])
            if not confirmation or not hashlib.sha256(confirmation.encode()).digest() == hashlib.sha256(expected.encode()).digest():
                raise RestoreError("explicit confirmation does not match target and backup")
            if not services_stopped:
                raise RestoreError("API, worker, and maintenance must be stopped")
            try:
                details = self.preflight.inspect(target)
            except Exception:
                raise RestoreError("destination preflight failed") from None
            parsed = urlsplit(target.uri)
            endpoint = parsed.hostname or ""
            if parsed.port:
                endpoint += f":{parsed.port}"
            username = parsed.username or ""
            if (details.get("instance_id") != target.instance_id
                    or details.get("database") != target.database
                    or details.get("empty") is not True
                    or details.get("api_active") is not False
                    or details.get("worker_active") is not False
                    or details.get("maintenance_active") is not False
                    or details.get("source_reachable") is not False
                    or details.get("credential_valid") is not True
                    or details.get("restore_role_minimal") is not True
                    or details.get("endpoint") != endpoint
                    or details.get("authenticated_user") != username):
                raise RestoreError("destination preflight failed")
            if self.runner.version(timeout=min(30, self.timeout_seconds)) != _EXPECTED_TOOLS_VERSION:
                raise RestoreError("mongorestore version is incompatible")
            server_version = details.get("mongo_version")
            if (not isinstance(server_version, str)
                    or not re.match(r"^\d+\.", server_version)
                    or server_version.split(".", 1)[0] != manifest["mongo_version"].split(".", 1)[0]):
                raise RestoreError("MongoDB version major is incompatible")
            # Recheck immediately before the first mutation. The destination must
            # still be empty and the source unreachable after tool/version checks.
            try:
                latest = self.preflight.inspect(target)
            except Exception:
                raise RestoreError("destination preflight revalidation failed") from None
            required_preflight = (
                "instance_id", "database", "empty", "api_active", "worker_active",
                "maintenance_active", "source_reachable", "credential_valid",
                "restore_role_minimal", "endpoint", "authenticated_user",
                "mongo_version",
            )
            if (
                not isinstance(latest, dict)
                or any(latest.get(key) != details.get(key) for key in required_preflight)
                or latest.get("empty") is not True
                or latest.get("source_reachable") is not False
            ):
                raise RestoreError("destination preflight changed before restore")
        except BaseException:
            lock.release()
            raise
        started = time.time()
        record = {"status": "started", "target_instance_id": target.instance_id,
                  "database": target.database, "backup": Path(backup).name,
                  "sha256": manifest["sha256"], "started_at": started,
                  "restore_run_id": run_id,
                  "restore_lock_path": str(self.lock_path.resolve()),
                  "processing_enabled": False}
        try:
            self._write_evidence(record)
            mutation_started = True
            config = ("uri: " + json.dumps(target.uri) + "\n").encode()
            namespaces = tuple(f'{manifest["database"]}.{c}' for c in manifest["collections"])
            outcome = self.runner.restore(config=config, archive=archive,
                                          database=target.database,
                                          namespaces=namespaces,
                                          timeout=self.timeout_seconds)
            if outcome != "completed":
                raise RestoreTerminationUnconfirmed(
                    config_path=None, process_id=None,
                )
            record.update(status="completed", outcome=outcome, completed_at=time.time())
            journal.append(
                run_id, Phase.PREFLIGHT, "restore_completed",
                backup=Path(backup).name,
                target_instance_id=target.instance_id,
                database=target.database,
                backup_sha256=manifest["sha256"],
            )
            return record.copy()
        except BaseException as error:
            uncertain = isinstance(error, RestoreTerminationUnconfirmed)
            record.update(status="recovery_required" if uncertain else
                          "interrupted" if isinstance(error, (KeyboardInterrupt, RestoreInterrupted)) else "partial",
                          error_type=type(error).__name__, completed_at=time.time())
            failure_diagnostic = getattr(error, "evidence", None)
            if isinstance(failure_diagnostic, dict):
                record["failure_diagnostic"] = failure_diagnostic
            if uncertain:
                record.update(process_id=error.process_id,
                              protected_config_path=error.config_path)
                journal.append(
                    run_id, Phase.PREFLIGHT, "restore_termination_unconfirmed",
                    backup=Path(backup).name,
                    target_instance_id=target.instance_id,
                    process_id=error.process_id,
                    protected_config_path=error.config_path,
                )
            raise RestoreInterrupted("restore incomplete; destination remains isolated") from None
        finally:
            try:
                self._write_evidence(record)
            except BaseException:
                preserve_lock = mutation_started
                if preserve_lock:
                    journal.append(
                        run_id, Phase.PREFLIGHT, "restore_evidence_write_failed",
                        backup=Path(backup).name,
                        target_instance_id=target.instance_id,
                    )
                raise RestoreInterrupted(
                    "restore evidence could not be persisted; retain lock and isolated destination"
                )
            finally:
                if record.get("status") == "recovery_required" or preserve_lock:
                    lock.retain_for_recovery()
                else:
                    lock.release()

    def _write_evidence(self, record: dict):
        self.evidence_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.evidence_path.with_name(self.evidence_path.name + ".tmp")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(record, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.evidence_path)
        _fsync_directory(self.evidence_path.parent)
