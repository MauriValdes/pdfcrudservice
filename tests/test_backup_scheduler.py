import asyncio
import hashlib
import json

import pytest

from src.maintenance.backup_scheduler import BackupScheduler
from src.maintenance.backup_dump import AtomicBackupPublisher, DumpRequest, TemporaryMongoDump
from src.maintenance.offline_maintenance import (
    Evidence, OfflineMaintenance, OfflineSettings, read_journal,
)


def valid_backup(root, name, stamp, *, database="processed_pdfs"):
    from datetime import datetime

    label = name
    dt = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    token = dt.isoformat().replace("+00:00", "Z").replace(":", "").replace("-", "")
    name = f"backup-{token}-run-{name}"
    path = root / name
    path.mkdir()
    payload = b"valid-" + name.encode()
    (path / "archive.archive").write_bytes(payload)
    (path / "manifest.json").write_text(json.dumps({
        "created_at_utc": stamp, "size_bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
        "mongo_version": "8.0.0", "tools_version": "100.20.1",
        "database": database,
        "collections": ["processed_pdfs", "fs.files", "fs.chunks"],
        "run_id": f"run-{label}", "mode": "offline",
        "validation": {"passed": True, "verifier": "fixture"},
    }))
    return path


@pytest.mark.asyncio
async def test_retains_seven_valid_by_manifest_date_and_preserves_unknown(tmp_path):
    for day in range(1, 10):
        valid_backup(tmp_path, f"old-{day}", f"2026-01-{day:02}T00:00:00Z")
    invalid = tmp_path / "invalid"
    invalid.mkdir()
    (invalid / "manifest.json").write_text("{}")
    unknown = tmp_path / "notes.txt"
    unknown.write_text("keep")
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    await scheduler.run_once(lambda *, max_archive_bytes: valid_backup(tmp_path, "new", "2026-02-01T00:00:00Z"))
    retained = {p.name for p in tmp_path.iterdir() if p.is_dir() and p.name.startswith("backup-")}
    expected = {
        f"backup-20260201T000000Z-run-new",
        *{
            f"backup-202601{day:02}T000000Z-run-old-{day}"
            for day in range(4, 10)
        },
    }
    assert retained == expected
    assert invalid.exists()
    assert unknown.exists()


@pytest.mark.asyncio
async def test_failed_publication_preserves_old_and_lock_excludes_full_cycle(tmp_path):
    old = valid_backup(tmp_path, "old", "2026-01-01T00:00:00Z")
    entered, release = asyncio.Event(), asyncio.Event()
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")

    async def slow(*, max_archive_bytes):
        entered.set()
        await release.wait()
        raise RuntimeError("publish failed")

    first = asyncio.create_task(scheduler.run_once(slow))
    await entered.wait()
    with pytest.raises(RuntimeError, match="already running"):
        await scheduler.run_once(
            lambda *, max_archive_bytes: valid_backup(
                tmp_path, "second", "2026-02-01T00:00:00Z"
            )
        )
    release.set()
    with pytest.raises(RuntimeError):
        await first
    assert old.exists()


@pytest.mark.asyncio
async def test_retention_does_not_follow_symlink(tmp_path):
    valid_backup(tmp_path, "old", "2026-01-01T00:00:00Z")
    outside = tmp_path.parent / "outside"
    outside.mkdir(exist_ok=True)
    sentinel = outside / "manifest.json"
    sentinel.write_text("untouched")
    try:
        (tmp_path / "link").symlink_to(outside, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    await scheduler.run_once(lambda *, max_archive_bytes: valid_backup(tmp_path, "new", "2026-02-01T00:00:00Z"))
    assert sentinel.read_text() == "untouched"


@pytest.mark.asyncio
async def test_daily_scheduler_is_disabled_by_default_and_storage_limit_fails_closed(tmp_path):
    alerts = []
    scheduler = BackupScheduler(
        tmp_path, tmp_path / "run.lock", temporary_limit_bytes=2, alert=alerts.append
    )
    called = False

    async def should_not_run():
        nonlocal called
        called = True

    await scheduler.run_daily(should_not_run)
    assert not called
    (tmp_path / "stray.tmp").write_bytes(b"too large")
    with pytest.raises(RuntimeError, match="budget"):
        await scheduler.run_once(lambda *, max_archive_bytes: valid_backup(
            tmp_path, "not-published", "2026-02-01T00:00:00Z"
        ))
    assert not list(tmp_path.glob("*-not-published"))
    assert alerts


@pytest.mark.asyncio
async def test_preexisting_callback_result_cannot_trigger_retention(tmp_path):
    old = [valid_backup(tmp_path, f"old-{n}", f"2026-01-{n:02}T00:00:00Z") for n in range(1, 9)]
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    with pytest.raises(ValueError, match="new"):
        await scheduler.run_once(lambda *, max_archive_bytes: old[0])
    assert all(path.exists() for path in old)


@pytest.mark.asyncio
async def test_second_same_process_run_is_rejected_immediately(tmp_path):
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    entered, release = asyncio.Event(), asyncio.Event()

    async def slow(*, max_archive_bytes):
        entered.set()
        await release.wait()
        return valid_backup(tmp_path, "created", "2026-02-01T00:00:00Z")

    first = asyncio.create_task(scheduler.run_once(slow))
    await entered.wait()
    second = asyncio.create_task(
        scheduler.run_once(lambda *, max_archive_bytes: None)
    )
    try:
        await asyncio.sleep(0)
        assert second.done(), "concurrent run must be rejected immediately"
        with pytest.raises(RuntimeError, match="already running"):
            await second
    finally:
        if not second.done():
            second.cancel()
            await asyncio.gather(second, return_exceptions=True)
        release.set()
    await first


def test_validation_requires_atomic_publisher_name_and_exact_manifest(tmp_path):
    path = valid_backup(tmp_path, "strict", "2026-01-01T00:00:00Z")
    (path / "extra.txt").write_text("unknown")
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    with pytest.raises(ValueError):
        scheduler._valid_backup(path)


def test_validation_uses_configured_database_and_rejects_other_sources(tmp_path):
    authorized = valid_backup(
        tmp_path, "authorized-source", "2026-01-01T00:00:00Z",
        database="b5_source_data",
    )
    scheduler = BackupScheduler(
        tmp_path, tmp_path / "run.lock", expected_database="b5_source_data"
    )

    assert scheduler._valid_backup(authorized)

    unauthorized = valid_backup(
        tmp_path, "unauthorized-source", "2026-01-02T00:00:00Z",
        database="other_source",
    )
    with pytest.raises(ValueError, match="configured database"):
        scheduler._valid_backup(unauthorized)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("database", "other_db"),
        ("collections", ["processed_pdfs", "fs.files", "fs.files"]),
        ("mongo_version", ""),
        ("tools_version", ""),
        ("run_id", ""),
        ("validation", {"passed": True, "verifier": ""}),
    ],
)
def test_validation_rejects_semantically_invalid_manifest(tmp_path, field, value):
    path = valid_backup(tmp_path, "semantic", "2026-01-01T00:00:00Z")
    manifest_path = path / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest[field] = value
    manifest_path.write_text(json.dumps(manifest))
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    with pytest.raises(ValueError):
        scheduler._valid_backup(path)


@pytest.mark.asyncio
async def test_budget_counts_source_and_publisher_stage_and_reserves_two_copies(tmp_path):
    destination = tmp_path / "backups"
    destination.mkdir(mode=0o700)
    source = tmp_path / "dump-tmp"
    source.mkdir(mode=0o700)
    (source / "mongo.archive.tmp").write_bytes(b"x" * 20)
    stage = destination / ".atomic-stage.tmp"
    stage.mkdir(mode=0o700)
    (stage / "archive.archive").write_bytes(b"x" * 20)
    scheduler = BackupScheduler(
        destination,
        tmp_path / "lock",
        temporary_directory=source,
        temporary_limit_bytes=100,
    )
    captured = []

    def publish(*, max_archive_bytes):
        captured.append(max_archive_bytes)
        return valid_backup(destination, "budget", "2026-02-01T00:00:00Z")

    await scheduler.run_once(publish)
    assert captured == [30]


@pytest.mark.asyncio
async def test_no_budget_fails_before_callback(tmp_path):
    destination = tmp_path / "backups"
    destination.mkdir(mode=0o700)
    source = tmp_path / "dump-tmp"
    source.mkdir(mode=0o700)
    (source / "mongo.archive.tmp").write_bytes(b"x" * 60)
    (destination / ".atomic.tmp").mkdir(mode=0o700)
    (destination / ".atomic.tmp" / "archive").write_bytes(b"x" * 40)
    called = False
    scheduler = BackupScheduler(
        destination, tmp_path / "lock", temporary_directory=source,
        temporary_limit_bytes=100,
    )

    def publish(*, max_archive_bytes):
        nonlocal called
        called = True

    with pytest.raises(RuntimeError, match="budget"):
        await scheduler.run_once(publish)
    assert not called


@pytest.mark.asyncio
async def test_composes_real_window_dump_publisher_and_scheduler_without_double_lock(tmp_path):
    from datetime import datetime, timezone

    class OfflineAdapter:
        def __init__(self):
            self.calls = []

        def evidence(self, operation, **details):
            self.calls.append(operation)
            return Evidence(operation, True, False, details)

        async def validate_preconditions(self, *, phase):
            return self.evidence(
                "validate_preconditions", preconditions_valid=True, phase=phase.value
            )

        async def preflight(self):
            return self.evidence("preflight", writer_inventory_complete=True)

        async def quarantine_network(self):
            return self.evidence(
                "quarantine_network", all_writer_routes_blocked=True,
                existing_sessions_blocked=True, external_writers_enumerated=True,
            )

        async def control_restarts(self):
            return self.evidence("control_restarts", writer_restarts_disabled=True)

        async def drain_writers(self):
            return self.evidence("drain_writers", writers_drained=True)

        async def recover_mongo(self):
            return self.evidence(
                "recover_mongo", journal_recovered=True, same_volume=True,
                writers_absent=True,
            )

        async def wait_mongo_ready(self):
            return self.evidence("wait_mongo_ready", mongo_ready=True)

        async def probe_offline_allowed(self):
            return self.evidence("probe_offline_allowed", connection_allowed=True)

        async def probe_writer_denied(self):
            return self.evidence(
                "probe_writer_denied", connection_denied=True,
                stopped_writer_endpoints_absent=True,
            )

        async def inspect_connections(self):
            return self.evidence("inspect_connections", unexpected_connections=False)

        async def validate_window(self, *, operation, candidate_id=None):
            self.calls.append("validate_window")
            return Evidence(
                "validate_window", True, False,
                {
                    "operation": operation, "window_valid": True,
                    "resource_identities_valid": True, "topology_valid": True,
                    "mongo_ip_current": True, "writers_absent": True,
                    "restart_policies_disabled": True,
                },
            )

    class Process:
        def __init__(self):
            self.stdout = asyncio.StreamReader()
            self.stdout.feed_data(b"synthetic archive data")
            self.stdout.feed_eof()
            self.stderr = asyncio.StreamReader()
            self.stderr.feed_eof()
            self.returncode = 0

        async def wait(self):
            return 0

        def terminate(self):
            pass

        def kill(self):
            pass

    class Runner:
        async def version(self, *, timeout):
            return "100.20.1"

        async def start(self, **_kwargs):
            return Process()

    class Verifier:
        def verify(self, archive):
            return archive.stat().st_size > 0

    source = tmp_path / "source"
    destination = tmp_path / "backups"
    source.mkdir()
    destination.mkdir()
    if __import__("os").name == "posix":
        source.chmod(0o700)
        destination.chmod(0o700)
    journal_path = source / "journal.jsonl"
    lock_path = tmp_path / "offline.lock"
    offline_adapter = OfflineAdapter()
    offline_result = await OfflineMaintenance(
        offline_adapter,
        journal_path=journal_path,
        lock_path=lock_path,
        settings=OfflineSettings(operation_timeout_seconds=2, total_timeout_seconds=30),
    ).run()
    window = offline_result.window
    assert window is not None
    run_id = window.run_id
    journal = window.journal
    request = DumpRequest(
        uri="mongodb://backup:secret@mongo:27017/processed_pdfs",
        database="processed_pdfs",
        collections=("processed_pdfs", "fs.files", "fs.chunks"),
    )
    dumper = TemporaryMongoDump(Runner(), temporary_directory=source)
    publisher = AtomicBackupPublisher(
        destination, Verifier(), mongo_version="8.0.0",
        journal_path=journal_path,
        clock=lambda: datetime(2026, 2, 1, tzinfo=timezone.utc),
    )
    scheduler = BackupScheduler(
        destination, lock_path,
        temporary_directory=source, temporary_limit_bytes=1024,
    )

    async def publish(*, max_archive_bytes, authorization):
        archive = await dumper.dump(
            window, request, max_archive_bytes=max_archive_bytes,
            authorization=authorization,
        )
        return await publisher.publish(
            archive, request=request, run_id=run_id, dump_succeeded=True
        )

    try:
        conflicting = BackupScheduler(
            destination, tmp_path / "different.lock", temporary_directory=source
        )
        with pytest.raises(ValueError, match="configured operator lock"):
            await conflicting.run_once(publish, window=window)
        await window.assert_active()
        published = await scheduler.run_once(publish, window=window)
        await window.assert_active()
        assert published.is_dir()
        event_names = [record["event"] for record in read_journal(journal_path)]
        assert "offline_window_opened" in event_names
        assert "backup_dump_started" in event_names
        assert "backup_dump_completed" in event_names
    finally:
        await window.close()
    assert read_journal(journal_path)[-1]["event"] == "offline_window_closed"


def test_archive_hash_is_streamed(tmp_path, monkeypatch):
    path = valid_backup(tmp_path, "stream", "2026-01-01T00:00:00Z")
    archive = path / "archive.archive"

    def forbidden(*_args, **_kwargs):
        raise AssertionError("whole-file read is forbidden")

    monkeypatch.setattr(type(archive), "read_bytes", forbidden)
    scheduler = BackupScheduler(tmp_path, tmp_path / "run.lock")
    scheduler._valid_backup(path)


def test_destination_rejects_mongodb_volume_overlap_and_symlinks(tmp_path):
    mongo = tmp_path / "mongo"
    mongo.mkdir(mode=0o700)
    child = mongo / "backups"
    child.mkdir(mode=0o700)
    scheduler = BackupScheduler(
        child, tmp_path / "lock", mongo_data_directory=mongo
    )
    with pytest.raises(ValueError, match="MongoDB"):
        scheduler._validate_destination()
    link = tmp_path / "linked"
    try:
        link.symlink_to(tmp_path, target_is_directory=True)
    except (OSError, NotImplementedError):
        return
    scheduler = BackupScheduler(link, tmp_path / "lock", mongo_data_directory=mongo)
    with pytest.raises(ValueError, match="symlinks"):
        scheduler._validate_destination()


@pytest.mark.skipif(__import__("os").name != "posix", reason="POSIX permissions")
def test_destination_requires_private_posix_mode(tmp_path):
    scheduler = BackupScheduler(tmp_path, tmp_path / "lock")
    tmp_path.chmod(0o755)
    try:
        with pytest.raises(ValueError, match="private"):
            scheduler._validate_destination()
    finally:
        tmp_path.chmod(0o700)


def test_temporary_directory_validates_permissions_symlinks_and_mongo_separation(tmp_path):
    source = tmp_path / "source"
    source.mkdir(mode=0o700)
    destination = tmp_path / "backups"
    destination.mkdir(mode=0o700)
    mongo = tmp_path / "mongo"
    mongo.mkdir(mode=0o700)
    scheduler = BackupScheduler(
        destination, tmp_path / "lock", temporary_directory=source,
        mongo_data_directory=mongo,
    )
    assert scheduler._check_temporary_usage() > 0
    linked = tmp_path / "linked-source"
    try:
        linked.symlink_to(source, target_is_directory=True)
    except (OSError, NotImplementedError):
        linked = None
    if linked is not None:
        symlink_scheduler = BackupScheduler(
            destination, tmp_path / "lock", temporary_directory=linked,
            mongo_data_directory=mongo,
        )
        with pytest.raises(ValueError, match="symlinks"):
            symlink_scheduler._check_temporary_usage()
    nested = mongo / "temporary"
    nested.mkdir(mode=0o700)
    mongo_scheduler = BackupScheduler(
        destination, tmp_path / "lock", temporary_directory=nested,
        mongo_data_directory=mongo,
    )
    with pytest.raises(ValueError, match="MongoDB"):
        mongo_scheduler._check_temporary_usage()
    if __import__("os").name == "posix":
        source.chmod(0o755)
        try:
            with pytest.raises(ValueError, match="private"):
                scheduler._check_temporary_usage()
        finally:
            source.chmod(0o700)


@pytest.mark.asyncio
async def test_recovery_lock_acquire_failure_is_not_released(tmp_path, monkeypatch):
    import src.maintenance.backup_scheduler as module

    calls = []

    class RecoveryLock:
        def __init__(self, path):
            self.path = path

        def acquire(self):
            calls.append("acquire")
            raise RuntimeError("recovery_required")

        def release(self):
            calls.append("release")

    monkeypatch.setattr(module, "FileOperatorLock", RecoveryLock)
    scheduler = BackupScheduler(tmp_path, tmp_path / "offline.lock")
    with pytest.raises(RuntimeError, match="recovery_required"):
        await scheduler.run_once(lambda *, max_archive_bytes: None)
    assert calls == ["acquire"]
