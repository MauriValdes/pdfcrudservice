from __future__ import annotations

import asyncio
import errno
import os
from pathlib import Path

import pytest

from src.maintenance.backup_dump import (
    BackupDumpFailed,
    BackupDumpTimeout,
    BackupToolIncompatible,
    BackupToolUnavailable,
    DockerExecMongoDumpRunner,
    DumpRequest,
    TemporaryMongoDump,
    _sanitize_diagnostic,
)
from src.maintenance.offline_maintenance import DurableJournal, Phase, read_journal


URI = (
    "mongodb://pdf_mongo_backup:secret-fixture-password@mongo:27017/isolation_lab"
    "?authSource=isolation_lab&directConnection=true"
)
REQUEST = DumpRequest(
    uri=URI,
    database="isolation_lab",
    collections=("processed_pdfs", "fs.files", "fs.chunks"),
)


class FakeWindow:
    def __init__(self, state: Path):
        self.run_id = "backup-test-run"
        self.journal = DurableJournal(state / "journal.jsonl")
        self.action_lock = asyncio.Lock()
        self.remaining_seconds = 60
        self.assertions = 0
        self.revoked = False

    def serialize_actions(self):
        return self.action_lock

    async def assert_active(self):
        self.assertions += 1
        if self.revoked:
            raise RuntimeError("revoked")

    async def revoke(self, _reason):
        self.revoked = True


class FakeProcess:
    def __init__(self, payload=b"archive", returncode=0, *, hang=False, on_exit=None):
        self.stdin = None
        self.stdout = asyncio.StreamReader()
        self.stderr = asyncio.StreamReader()
        self.stdout.feed_data(payload)
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self.returncode = returncode
        self._hang = hang
        self._stopped = asyncio.Event()
        self._on_exit = on_exit
        if returncode is not None:
            self._stopped.set()

    async def wait(self):
        await self._stopped.wait()
        return self.returncode

    def _stop(self, code):
        if self.returncode is None:
            self.returncode = code
            self._stopped.set()
            if self._on_exit:
                self._on_exit()

    def terminate(self):
        self._stop(-15)

    def kill(self):
        self._stop(-9)


class FakeRunner:
    def __init__(self, *, version="100.20.1", process=None):
        self.tools_version = version
        self.process = process
        self.started = 0
        self.configs = []
        self.active = 0
        self.peak = 0

    async def version(self, *, timeout):
        if self.tools_version is None:
            raise BackupToolUnavailable("mongodump missing")
        return self.tools_version

    async def start(self, *, config, database, collections):
        self.started += 1
        self.configs.append((config, database, collections))
        self.active += 1
        self.peak = max(self.peak, self.active)

        def exited():
            self.active -= 1

        process = self.process or FakeProcess(on_exit=exited)
        process._on_exit = exited
        if process.returncode is not None:
            exited()
        return process


@pytest.mark.asyncio
async def test_docker_runner_sends_db_and_archive_without_nsinclude(monkeypatch):
    calls = []

    class Input:
        def write(self, _data):
            pass

        async def drain(self):
            pass

        def close(self):
            pass

    class Process:
        stdin = Input()
        stdout = asyncio.StreamReader()
        stderr = asyncio.StreamReader()
        returncode = None

    async def create(*args, **kwargs):
        calls.append(args)
        return Process()

    monkeypatch.setattr(
        "src.maintenance.backup_dump.asyncio.create_subprocess_exec", create
    )
    runner = DockerExecMongoDumpRunner("offline-container")
    process = await runner.start(
        config=b"uri: mongodb://private\n",
        database=REQUEST.database,
        collections=REQUEST.collections,
    )
    assert calls[0][-3:] == ("--db", "isolation_lab", "--archive")
    assert "--nsInclude" not in calls[0]
    assert "mongodump --config \"$cfg\" \"$@\"" in calls[0][6]
    process._stderr_task.cancel()
    await asyncio.gather(process._stderr_task, return_exceptions=True)


def test_mongodump_diagnostic_redacts_credentials_uri_and_config():
    detail = _sanitize_diagnostic(
        b"authentication failed mongodb://user:secret@host/db "
        b"password=secret /tmp/pdf-mongodump-AbCd1234.yaml",
        URI,
    )
    assert "secret" not in detail
    assert "mongodb://" not in detail
    assert "pdf-mongodump-" not in detail
    assert "authentication failed" in detail


def private_directory(path: Path) -> Path:
    path.mkdir(mode=0o700)
    if os.name == "posix":
        path.chmod(0o700)
    return path


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="POSIX mode-bit guarantee")
async def test_dump_creates_only_private_temporary_archive_and_journals_success(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    runner = FakeRunner()

    archive = await TemporaryMongoDump(
        runner, temporary_directory=target
    ).dump(window, REQUEST)

    assert archive.parent == target
    assert archive.name.endswith(".archive.tmp")
    assert archive.read_bytes() == b"archive"
    assert archive.stat().st_mode & 0o777 == 0o600
    assert sorted(path.name for path in target.glob("*")) == sorted(
        [archive.name, "journal.jsonl"]
    )
    records = read_journal(target / "journal.jsonl")
    assert [record["event"] for record in records] == [
        "backup_dump_started",
        "backup_dump_completed",
    ]
    assert records[-1]["phase"] == Phase.BACKUP.value
    assert records[-1]["bytes_written"] == len(b"archive")
    assert b"secret-fixture-password" not in runner.configs[0][0] or (
        runner.configs[0][0].decode().count("secret-fixture-password") == 1
    )
    assert all(
        "secret-fixture-password" not in str(record) for record in records
    )


@pytest.mark.asyncio
async def test_missing_or_incompatible_tool_fails_before_creating_archive(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    dumper = TemporaryMongoDump(
        FakeRunner(version=None), temporary_directory=target
    )

    with pytest.raises(BackupToolUnavailable):
        await dumper.dump(window, REQUEST)

    assert not list(target.glob("mongo-dump-*"))


@pytest.mark.asyncio
async def test_incompatible_tool_version_fails_closed(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)

    with pytest.raises(BackupToolIncompatible):
        await TemporaryMongoDump(
            FakeRunner(version="100.19.0"), temporary_directory=target
        ).dump(window, REQUEST)

    assert not list(target.glob("mongo-dump-*"))


@pytest.mark.asyncio
async def test_authentication_failure_removes_partial_archive_and_keeps_failure_journal(
    tmp_path,
):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    runner = FakeRunner(process=FakeProcess(b"partial", returncode=18))

    with pytest.raises(BackupDumpFailed, match="status 18"):
        await TemporaryMongoDump(
            runner, temporary_directory=target
        ).dump(window, REQUEST)

    assert not list(target.glob("mongo-dump-*"))
    records = read_journal(target / "journal.jsonl")
    assert [record["event"] for record in records] == [
        "backup_dump_started",
        "backup_dump_failed",
    ]
    assert all("secret-fixture-password" not in str(record) for record in records)


@pytest.mark.asyncio
async def test_disk_full_during_archive_sync_does_not_leave_an_archive(
    tmp_path, monkeypatch
):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    runner = FakeRunner()
    original_fsync = os.fsync
    sync_calls = 0

    def disk_full(fd):
        nonlocal sync_calls
        sync_calls += 1
        if sync_calls == 2:
            raise OSError(errno.ENOSPC, "no space left")
        return original_fsync(fd)

    monkeypatch.setattr("src.maintenance.backup_dump.os.fsync", disk_full)
    with pytest.raises(OSError) as caught:
        await TemporaryMongoDump(
            runner, temporary_directory=target
        ).dump(window, REQUEST)

    assert caught.value.errno == errno.ENOSPC
    assert runner.started == 1
    assert not list(target.glob("mongo-dump-*"))
    assert read_journal(target / "journal.jsonl")[-1]["event"] == "backup_dump_failed"


@pytest.mark.asyncio
async def test_timeout_stops_process_and_removes_partial_archive(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    process = FakeProcess(b"", returncode=None, hang=True)
    runner = FakeRunner(process=process)

    with pytest.raises(BackupDumpTimeout):
        await TemporaryMongoDump(
            runner,
            temporary_directory=target,
            timeout_seconds=0.02,
        ).dump(window, REQUEST)

    assert process.returncode == -15
    assert not list(target.glob("mongo-dump-*"))


@pytest.mark.asyncio
async def test_start_is_bounded_and_ambiguous_start_revokes_window(tmp_path):
    target = private_directory(tmp_path / "private")

    class SlowStartRunner(FakeRunner):
        async def start(self, **_kwargs):
            self.started += 1
            await asyncio.Event().wait()

    window = FakeWindow(target)
    with pytest.raises(BackupDumpTimeout):
        await TemporaryMongoDump(
            SlowStartRunner(), temporary_directory=target, timeout_seconds=0.02
        ).dump(window, REQUEST)

    assert window.revoked
    assert not list(target.glob("mongo-dump-*"))
    assert read_journal(target / "journal.jsonl")[-1]["event"] == "backup_dump_failed"


@pytest.mark.asyncio
async def test_unconfirmed_remote_stop_revokes_window(tmp_path):
    target = private_directory(tmp_path / "private")

    class UnstoppableProcess(FakeProcess):
        async def stop_remote(self):
            return False

    process = UnstoppableProcess(b"", returncode=None, hang=True)
    window = FakeWindow(target)
    with pytest.raises(BackupDumpTimeout):
        await TemporaryMongoDump(
            FakeRunner(process=process),
            temporary_directory=target,
            timeout_seconds=0.02,
        ).dump(window, REQUEST)

    assert window.revoked
    assert process.returncode is None
    assert not list(target.glob("mongo-dump-*"))


@pytest.mark.asyncio
async def test_task_interruption_stops_process_removes_temp_and_is_journaled(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    process = FakeProcess(b"", returncode=None, hang=True)
    runner = FakeRunner(process=process)
    task = asyncio.create_task(
        TemporaryMongoDump(
            runner, temporary_directory=target, timeout_seconds=20
        ).dump(window, REQUEST)
    )
    while not runner.started:
        await asyncio.sleep(0)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert process.returncode == -15
    assert not list(target.glob("mongo-dump-*"))
    assert read_journal(target / "journal.jsonl")[-1]["event"] == "backup_dump_failed"


@pytest.mark.asyncio
async def test_simultaneous_dump_calls_share_window_exclusion(tmp_path):
    target = private_directory(tmp_path / "private")
    window = FakeWindow(target)
    runner = FakeRunner()
    dumper = TemporaryMongoDump(runner, temporary_directory=target)

    first, second = await asyncio.gather(
        dumper.dump(window, REQUEST),
        dumper.dump(window, REQUEST),
    )

    assert first != second
    assert runner.started == 2
    assert runner.peak == 1
