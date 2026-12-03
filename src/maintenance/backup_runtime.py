"""Explicit, fail-closed composition of offline dump, publication and scheduling."""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Callable

from src.maintenance.backup_dump import (
    AtomicBackupPublisher,
    DumpRequest,
    TemporaryMongoDump,
)
from src.maintenance.backup_scheduler import BackupScheduler
from src.maintenance.offline_maintenance import OfflineWindow, Phase, ProtocolError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BackupRuntimeConfig:
    enabled: bool = False
    destination_directory: str | Path = ""
    temporary_directory: str | Path = ""
    lock_path: str | Path = ""
    journal_path: str | Path = ""
    mongo_data_directory: str | Path | None = None
    request: DumpRequest | None = None
    mongo_version: str = ""
    daily_time: time = time(2, 0)
    temporary_limit_bytes: int = 10 * 1024**3
    timeout_seconds: float = 600
    max_archive_bytes: int = 10 * 1024**3

    def __post_init__(self):
        if type(self.enabled) is not bool:
            raise ValueError("enabled must be an explicit boolean")
        if not isinstance(self.daily_time, time):
            raise ValueError("daily_time must be a UTC wall-clock time")
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, (int, float))
            or self.timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be positive")
        for name in (
            "destination_directory", "temporary_directory", "lock_path",
            "journal_path", "mongo_version",
        ):
            if not str(getattr(self, name)).strip():
                raise ValueError(f"{name} must be explicitly configured")
        if not isinstance(self.request, DumpRequest):
            raise ValueError("an explicit dump request is required")
        for name in ("temporary_limit_bytes", "max_archive_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")


class OfflineBackupRuntime:
    """Compose existing backup primitives; B4 supplies real settings and verifier."""

    def __init__(
        self,
        config: BackupRuntimeConfig,
        *,
        dump_runner,
        archive_verifier,
        alert: Callable[[str], None] | None = None,
        scheduler_factory=BackupScheduler,
        dumper_factory=TemporaryMongoDump,
        publisher_factory=AtomicBackupPublisher,
    ):
        self.config = config
        self.enabled = config.enabled
        self.scheduler = scheduler_factory(
            config.destination_directory,
            config.lock_path,
            enabled=config.enabled,
            daily_time=config.daily_time,
            temporary_limit_bytes=config.temporary_limit_bytes,
            temporary_directory=config.temporary_directory,
            mongo_data_directory=config.mongo_data_directory,
            expected_database=config.request.database,
            alert=alert,
        )
        self.dumper = dumper_factory(
            dump_runner,
            temporary_directory=config.temporary_directory,
            timeout_seconds=config.timeout_seconds,
            max_archive_bytes=config.max_archive_bytes,
        )
        self.publisher = publisher_factory(
            config.destination_directory,
            archive_verifier,
            mongo_version=config.mongo_version,
            journal_path=config.journal_path,
        )

    async def run_once(self, window: OfflineWindow) -> Path:
        if not self.enabled:
            raise ProtocolError("backup runtime is disabled")
        if not isinstance(window, OfflineWindow):
            raise ProtocolError("backup requires an acquired OfflineWindow")
        publisher_journal = Path(self.publisher.journal_path).resolve()
        if publisher_journal != window.journal.path.resolve():
            raise ProtocolError(
                "backup publisher and offline window must share the durable journal"
            )

        async def publish(*, max_archive_bytes, authorization):
            await authorization.assert_active()
            archive = await self.dumper.dump(
                window,
                self.config.request,
                max_archive_bytes=min(
                    max_archive_bytes, self.config.max_archive_bytes
                ),
                authorization=authorization,
            )
            try:
                await authorization.assert_active()
                return await self.publisher.publish(
                    archive,
                    request=self.config.request,
                    run_id=window.run_id,
                    dump_succeeded=True,
                )
            finally:
                archive.unlink(missing_ok=True)

        window.journal.append(
            window.run_id, Phase.BACKUP, "backup_run_started",
            mode="manual_or_scheduled",
        )
        try:
            result = await self.scheduler.run_once(publish, window=window)
            window.journal.append(
                window.run_id, Phase.BACKUP, "backup_run_completed",
                backup=result.name,
            )
            return result
        except BaseException as error:
            window.journal.append(
                window.run_id, Phase.BACKUP, "backup_run_failed",
                exception_type=type(error).__name__,
            )
            logger.warning("Offline backup failed: exception_type=%s", type(error).__name__)
            raise

    async def run_daily(self, open_window: Callable[[], object]) -> None:
        """Opt-in scheduler; B4 owns how each authorized window is opened."""
        if not self.enabled:
            return
        while True:
            now = datetime.now(timezone.utc)
            target = now.replace(
                hour=self.config.daily_time.hour,
                minute=self.config.daily_time.minute,
                second=0,
                microsecond=0,
            )
            if target <= now:
                target += timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            window = await open_window()
            try:
                await self.run_once(window)
            except Exception:
                continue
            finally:
                await window.close()
