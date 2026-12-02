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
                raise RestoreError("mongorestore rejected the archive"
                                   + (f": {diagnostic}" if diagnostic else ""))
            return "completed"
        finally:
            if not keep_config:
                config_path.unlink(missing_ok=True)
                directory.rmdir()


class IsolatedBackupRestore:
    def __init__(self, *, backup_root: str | Path, lock_path: str | Path,
                 evidence_path: str | Path, allowlist: set[str],
                 database_allowlist: set[str],
                 preflight: RestorePreflight, runner: RestoreRunner,
                 timeout_seconds: float = 600, max_archive_bytes: int = 10 * 1024**3):
        if timeout_seconds <= 0 or max_archive_bytes <= 0:
            raise ValueError("restore limits must be positive")
        self.backup_root = Path(backup_root).resolve()
        self.lock_path = Path(lock_path)
        self.evidence_path = Path(evidence_path)
        self.allowlist = frozenset(allowlist)
        self.database_allowlist = frozenset(database_allowlist)
        self.preflight = preflight
        self.runner = runner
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
            BackupScheduler(directory.parent, self.lock_path)._valid_backup(directory)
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
