"""Create a private, temporary MongoDB archive under an active offline window.

This module intentionally stops after the dump. It does not validate, publish,
rename to a valid-backup name, or retain archives.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol
from urllib.parse import unquote

from src.maintenance.offline_maintenance import OfflineWindow, Phase

_COLLECTION_RE = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")
_DATABASE_RE = re.compile(r"^[A-Za-z0-9_-]{1,63}$")
_EXPECTED_TOOLS_VERSION = "100.20.1"
_CHUNK_SIZE = 1024 * 1024
_REQUIRED_COLLECTIONS = frozenset({"processed_pdfs", "fs.files", "fs.chunks"})
_MAX_ERROR_DETAIL = 1200
_MONGODB_URI_RE = re.compile(r"mongodb(?:\+srv)?://\S+", re.IGNORECASE)
_PASSWORD_RE = re.compile(
    r"(?i)(password|passwd|pwd)(\s*[=:]\s*)([^\s,;]+)"
)


class BackupDumpError(RuntimeError):
    """Base error whose message never contains a Mongo URI or process output."""


class BackupToolUnavailable(BackupDumpError):
    pass


class BackupToolIncompatible(BackupDumpError):
    pass


class BackupDumpFailed(BackupDumpError):
    pass


class BackupDumpTimeout(BackupDumpError):
    pass


@dataclass(frozen=True)
class DumpRequest:
    uri: str
    database: str
    collections: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.uri, str) or not self.uri.startswith("mongodb://"):
            raise ValueError("a MongoDB URI is required")
        if any(char in self.uri for char in "\r\n\x00"):
            raise ValueError("MongoDB URI contains invalid control characters")
        if not isinstance(self.database, str) or not _DATABASE_RE.fullmatch(
            self.database
        ):
            raise ValueError("database name is invalid")
        if (
            not self.collections
            or len(set(self.collections)) != len(self.collections)
            or any(
                not isinstance(name, str) or not _COLLECTION_RE.fullmatch(name)
                for name in self.collections
            )
        ):
            raise ValueError("collection selection is invalid")
        if set(self.collections) != _REQUIRED_COLLECTIONS:
            raise ValueError("backup selection must contain exactly the required collections")


class DumpProcess(Protocol):
    stdin: asyncio.StreamWriter | None
    stdout: asyncio.StreamReader | None
    stderr: asyncio.StreamReader | None
    returncode: int | None

    async def wait(self) -> int: ...
    def terminate(self) -> None: ...
    def kill(self) -> None: ...


class MongoDumpRunner(Protocol):
    async def version(self, *, timeout: float) -> str: ...

    async def start(
        self, *, config: bytes, database: str, collections: tuple[str, ...]
    ) -> DumpProcess: ...


class DockerExecMongoDumpRunner:
    """Run mongodump inside the already-allowlisted offline client container.

    Credentials travel through stdin into a mode-0600 in-container config file;
    neither the URI nor the password is included in argv or process output.
    """

    _SCRIPT = (
        "set -eu; umask 077; "
        "cfg=$(mktemp /tmp/pdf-mongodump-XXXXXXXX.yaml); "
        "trap 'rm -f \"$cfg\"' EXIT HUP INT TERM; "
        "cat > \"$cfg\"; "
        "mongodump --config \"$cfg\" \"$@\" & "
        "dump_pid=$!; "
        "printf 'PDF_BACKUP_MONGODUMP_PID=%s\\n' \"$dump_pid\" >&2; "
        "wait \"$dump_pid\""
    )
    def __init__(
        self,
        container_id: str,
        *,
        docker: str = "docker",
        expected_version: str = _EXPECTED_TOOLS_VERSION,
    ):
        if not container_id or any(char.isspace() for char in container_id):
            raise ValueError("offline container identity is invalid")
        self.container_id = container_id
        self.docker = docker
        self.expected_version = expected_version

    async def version(self, *, timeout: float) -> str:
        try:
            process = await asyncio.create_subprocess_exec(
                self.docker,
                "exec",
                self.container_id,
                "mongodump",
                "--version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as error:
            raise BackupToolUnavailable("Docker executable is unavailable") from error
        try:
            stdout, _ = await asyncio.wait_for(process.communicate(), timeout)
        except TimeoutError as error:
            process.kill()
            await process.wait()
            raise BackupToolUnavailable("mongodump version check timed out") from error
        if process.returncode != 0:
            raise BackupToolUnavailable("mongodump is unavailable in offline client")
        output = stdout.decode("utf-8", errors="replace")
        match = re.search(r"mongodump version:\s*([0-9.]+)", output)
        if not match:
            raise BackupToolUnavailable("mongodump returned no recognizable version")
        if match.group(1) != self.expected_version:
            raise BackupToolIncompatible("mongodump version is not approved")
        return match.group(1)

    async def start(
        self, *, config: bytes, database: str, collections: tuple[str, ...]
    ) -> DumpProcess:
        args = [
            "--db",
            database,
            "--archive",
        ]
        if set(collections) != _REQUIRED_COLLECTIONS:
            raise ValueError("backup selection does not match the authorized database dump")
        try:
            process = await asyncio.create_subprocess_exec(
                self.docker,
                "exec",
                "-i",
                self.container_id,
                "sh",
                "-c",
                self._SCRIPT,
                "pdf-mongodump",
                *args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as error:
            raise BackupToolUnavailable("Docker executable is unavailable") from error
        if process.stdin is None:
            process.kill()
            await process.wait()
            raise BackupDumpFailed("could not provide private mongodump config")
        process.stdin.write(config)
        try:
            await process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError) as error:
            process.kill()
            await process.wait()
            raise BackupDumpFailed("mongodump rejected its private config") from error
        finally:
            process.stdin.close()
        return _DockerExecDumpProcess(
            process, docker=self.docker, container_id=self.container_id
        )


class _DockerExecDumpProcess:
    """Track and stop the in-container dump, not just the local Docker client."""

    def __init__(self, process, *, docker: str, container_id: str):
        self._process = process
        self._docker = docker
        self._container_id = container_id
        self.stdin = process.stdin
        self.stdout = process.stdout
        self.stderr = None
        self._remote_pid: int | None = None
        self._stderr_tail = bytearray()
        self._pid_ready = asyncio.Event()
        self._stderr_task = asyncio.create_task(self._capture_stderr())

    @property
    def returncode(self):
        return self._process.returncode

    async def _capture_stderr(self):
        stream = self._process.stderr
        if stream is None:
            return
        pending = b""
        while True:
            chunk = await stream.read(_CHUNK_SIZE)
            if not chunk:
                break
            self._stderr_tail.extend(chunk)
            if len(self._stderr_tail) > _MAX_ERROR_DETAIL:
                del self._stderr_tail[:-_MAX_ERROR_DETAIL]
            pending += chunk
            while b"\n" in pending:
                line, pending = pending.split(b"\n", 1)
                match = re.fullmatch(
                    rb"PDF_BACKUP_MONGODUMP_PID=([1-9][0-9]*)", line
                )
                if match:
                    self._remote_pid = int(match.group(1))
                    self._pid_ready.set()
            if len(pending) > 4096:
                pending = pending[-256:]
        if pending:
            match = re.fullmatch(rb"PDF_BACKUP_MONGODUMP_PID=([1-9][0-9]*)", pending)
            if match:
                self._remote_pid = int(match.group(1))
                self._pid_ready.set()

    def error_detail(self, uri: str) -> str:
        return _sanitize_diagnostic(bytes(self._stderr_tail), uri)

    async def wait(self):
        result = await self._process.wait()
        await asyncio.shield(self._stderr_task)
        return result

    def terminate(self):
        self._process.terminate()

    def kill(self):
        self._process.kill()

    async def stop_remote(self) -> bool:
        try:
            await asyncio.wait_for(self._pid_ready.wait(), 2)
        except TimeoutError:
            self._process.terminate()
            try:
                await asyncio.wait_for(self._process.wait(), 2)
            except TimeoutError:
                self._process.kill()
                await self._process.wait()
            return False

        for signal_name, wait_seconds in (("TERM", 2), ("KILL", 2)):
            try:
                kill = await asyncio.create_subprocess_exec(
                    self._docker,
                    "exec",
                    self._container_id,
                    "kill",
                    f"-{signal_name}",
                    str(self._remote_pid),
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                await asyncio.wait_for(kill.wait(), 3)
            except (FileNotFoundError, TimeoutError):
                return False
            try:
                await asyncio.wait_for(self._process.wait(), wait_seconds)
                return True
            except TimeoutError:
                continue
        return self._process.returncode is not None


class TemporaryMongoDump:
    """Dump selected collections to an unpublished, owner-private temporary file."""

    def __init__(
        self,
        runner: MongoDumpRunner,
        *,
        temporary_directory: str | Path,
        timeout_seconds: float = 600,
    ):
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or timeout_seconds <= 0
        ):
            raise ValueError("dump timeout must be positive")
        self.runner = runner
        self.temporary_directory = Path(temporary_directory)
        self.timeout_seconds = float(timeout_seconds)

    async def dump(
        self, window: OfflineWindow, request: DumpRequest
    ) -> Path:
        directory = self._validate_directory()
        action_lock = window.serialize_actions()
        async with action_lock:
            await window.assert_active()
            operation_deadline = min(
                time.monotonic() + self.timeout_seconds,
                time.monotonic() + window.remaining_seconds,
            )
            version = await self.runner.version(
                timeout=max(0.0, operation_deadline - time.monotonic())
            )
            if version != _EXPECTED_TOOLS_VERSION:
                raise BackupToolIncompatible("mongodump version is not approved")
            await window.assert_active()

            archive = directory / f"mongo-dump-{secrets.token_hex(16)}.archive.tmp"
            descriptor = os.open(
                archive,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            output = os.fdopen(descriptor, "wb")
            started = False
            process: DumpProcess | None = None
            byte_count = 0
            try:
                try:
                    window.journal.append(
                        window.run_id,
                        Phase.BACKUP,
                        "backup_dump_started",
                        database=request.database,
                        collections=list(request.collections),
                        tools_version=version,
                        temporary_name=archive.name,
                    )
                except BaseException:
                    await window.revoke("backup dump journal failure")
                    raise
                started = True
                config = (
                    "uri: "
                    + json.dumps(request.uri, ensure_ascii=True)
                    + "\n"
                ).encode("utf-8")
                start_timeout = min(
                    operation_deadline - time.monotonic(),
                    self._effective_timeout(window),
                )
                process = await asyncio.wait_for(
                    self.runner.start(
                        config=config,
                        database=request.database,
                        collections=request.collections,
                    ),
                    timeout=start_timeout,
                )
                byte_count = await self._copy_process_output(
                    process,
                    output,
                    min(
                        operation_deadline - time.monotonic(),
                        self._effective_timeout(window),
                    ),
                )
                output.flush()
                os.fsync(output.fileno())
                if process.returncode != 0:
                    detail = getattr(process, "error_detail", None)
                    diagnostic = detail(request.uri) if callable(detail) else ""
                    raise BackupDumpFailed(
                        f"mongodump exited with status {process.returncode}"
                        + (f": {diagnostic}" if diagnostic else "")
                    )
                if byte_count == 0:
                    raise BackupDumpFailed("mongodump produced an empty archive")

                await window.assert_active()
                window.journal.append(
                    window.run_id,
                    Phase.BACKUP,
                    "backup_dump_completed",
                    database=request.database,
                    collections=list(request.collections),
                    tools_version=version,
                    bytes_written=byte_count,
                    temporary_name=archive.name,
                )
                return archive
            except BaseException as error:
                if started and process is None:
                    await window.revoke(
                        "mongodump startup outcome could not be confirmed"
                    )
                if process is not None and process.returncode is None:
                    stopped = await self._stop_process(process)
                    if not stopped:
                        await window.revoke(
                            "mongodump process could not be confirmed stopped"
                        )
                try:
                    output.close()
                finally:
                    archive.unlink(missing_ok=True)
                if started:
                    try:
                        window.journal.append(
                            window.run_id,
                            Phase.BACKUP,
                            "backup_dump_failed",
                            error_type=type(error).__name__,
                            temporary_name=archive.name,
                        )
                    except BaseException:
                        await window.revoke("backup dump journal failure")
                if isinstance(error, asyncio.CancelledError):
                    raise
                if isinstance(error, TimeoutError):
                    raise BackupDumpTimeout("mongodump exceeded its deadline") from error
                raise
            finally:
                if not output.closed:
                    output.close()

    def _validate_directory(self) -> Path:
        try:
            info = self.temporary_directory.lstat()
        except OSError as error:
            raise ValueError("temporary directory is unavailable") from error
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise ValueError("temporary path must be a real directory")
        if os.name == "posix" and info.st_mode & 0o077:
            raise ValueError("temporary directory must be private (mode 0700)")
        if not os.access(self.temporary_directory, os.W_OK | os.X_OK):
            raise ValueError("temporary directory is not writable")
        return self.temporary_directory

    @staticmethod
    def _effective_timeout(window: OfflineWindow) -> float:
        remaining = window.remaining_seconds
        if remaining <= 0:
            raise TimeoutError("offline window expired before mongodump")
        return remaining

    async def _copy_process_output(
        self, process: DumpProcess, output, timeout: float
    ) -> int:
        if process.stdout is None:
            raise BackupDumpFailed("mongodump output pipe was not created")
        copied = 0

        async def copy_archive() -> None:
            nonlocal copied
            while True:
                chunk = await process.stdout.read(_CHUNK_SIZE)
                if not chunk:
                    return
                output.write(chunk)
                copied += len(chunk)

        async def discard_stderr() -> None:
            if process.stderr is not None:
                while await process.stderr.read(_CHUNK_SIZE):
                    pass

        async def wait_process() -> None:
            await process.wait()

        tasks = [
            asyncio.create_task(copy_archive()),
            asyncio.create_task(discard_stderr()),
            asyncio.create_task(wait_process()),
        ]
        try:
            await asyncio.wait_for(asyncio.gather(*tasks), timeout)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return copied

    @staticmethod
    async def _stop_process(process: DumpProcess) -> bool:
        stop_remote = getattr(process, "stop_remote", None)
        if callable(stop_remote):
            return await stop_remote()
        try:
            process.terminate()
            await asyncio.wait_for(process.wait(), 2)
        except (ProcessLookupError, TimeoutError):
            try:
                process.kill()
                await asyncio.wait_for(process.wait(), 2)
            except (ProcessLookupError, TimeoutError):
                return False
        return process.returncode is not None


def _sanitize_diagnostic(raw: bytes, uri: str) -> str:
    """Return a short stderr excerpt with URI/config secrets removed."""
    text = raw.decode("utf-8", errors="replace")
    text = text.replace(uri, "[redacted MongoDB URI]")
    try:
        from urllib.parse import urlsplit

        password = urlsplit(uri).password
        if password:
            text = text.replace(password, "[redacted]")
            text = text.replace(unquote(password), "[redacted]")
    except ValueError:
        pass
    text = _MONGODB_URI_RE.sub("[redacted MongoDB URI]", text)
    text = _PASSWORD_RE.sub(r"\1\2[redacted]", text)
    text = re.sub(r"(?i)(?:/tmp/)?pdf-mongodump-[A-Za-z0-9_-]+\.yaml", "[redacted config]", text)
    return " ".join(text.split())[:_MAX_ERROR_DETAIL]
