"""Opt-in daily backup orchestration and conservative valid-copy retention."""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import os
import re
import stat
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

from src.maintenance.backup_dump import DumpRequest
from src.maintenance.offline_maintenance import FileOperatorLock


class BackupScheduler:
    def __init__(
        self,
        destination_directory: str | Path,
        lock_path: str | Path,
        *,
        enabled: bool = False,
        daily_time: time = time(2, 0),
        temporary_limit_bytes: int = 10 * 1024**3,
        temporary_directory: str | Path | None = None,
        stale_after_seconds: float = 36 * 3600,
        mongo_data_directory: str | Path | None = None,
        expected_database: str = "processed_pdfs",
        alert=None,
    ):
        if temporary_limit_bytes <= 0 or stale_after_seconds <= 0:
            raise ValueError("storage and staleness limits must be positive")
        if not isinstance(expected_database, str) or not expected_database.strip():
            raise ValueError("expected backup database must be explicit")
        self.destination = Path(destination_directory)
        self.temporary_directory = Path(
            temporary_directory if temporary_directory is not None
            else destination_directory
        )
        self.lock_path = Path(lock_path)
        self.mongo_data_directory = (
            Path(mongo_data_directory) if mongo_data_directory is not None else None
        )
        self.expected_database = expected_database
        self.enabled = enabled
        self.daily_time = daily_time
        self.temporary_limit_bytes = temporary_limit_bytes
        self.stale_after_seconds = stale_after_seconds
        self.alert = alert or (lambda _message: None)
        self._running = False

    async def run_once(self, publish_backup, *, window=None):
        """Publish and retain under the shared window or scheduler-owned lock."""
        if self._running:
            raise RuntimeError("backup run is already running")
        if window is not None and (
            self.lock_path.resolve() != window.operator_lock_path.resolve()
        ):
            raise ValueError("backup window must own the configured operator lock")
        self._running = True
        try:
            if window is None:
                lock = FileOperatorLock(self.lock_path)
                lock.acquire()
                try:
                    return await self._run_under_lock(publish_backup, window=None)
                finally:
                    lock.release()
            async with window.exclusive_operation("backup") as authorization:
                return await self._run_under_lock(
                    publish_backup, window=window, authorization=authorization
                )
        finally:
            self._running = False

    async def _run_under_lock(self, publish_backup, *, window, authorization=None):
        try:
            self._validate_destination()
            if window is not None:
                await authorization.assert_active()
            existing = {item.resolve() for item in self.destination.iterdir()}
            remaining = self._check_temporary_usage()
            parameters = inspect.signature(publish_backup).parameters
            if "max_archive_bytes" not in parameters:
                raise TypeError(
                    "publisher callback must accept max_archive_bytes for incremental enforcement"
                )
            kwargs = {"max_archive_bytes": remaining}
            if authorization is not None:
                if "authorization" not in parameters:
                    raise TypeError("window-bound publisher must accept authorization")
                kwargs["authorization"] = authorization
            published = publish_backup(**kwargs)
            if hasattr(published, "__await__"):
                published = await published
            if window is not None:
                await authorization.assert_active()
            if published is None:
                raise ValueError("publisher did not return a newly published backup")
            published = Path(published)
            if published.resolve() in existing:
                raise ValueError("publisher callback did not publish a new backup")
            self._valid_backup(published)
            if window is not None:
                await authorization.assert_active()
            self._retain_seven()
            return published
        except BaseException as error:
            self.alert(f"backup run failed: {type(error).__name__}")
            raise

    async def run_daily(self, publish_backup):
        """Opt-in daily loop; scheduling is never enabled implicitly."""
        if not self.enabled:
            return
        while True:
            now = datetime.now(timezone.utc)
            self.check_backup_age(now=now)
            target = now.replace(
                hour=self.daily_time.hour, minute=self.daily_time.minute,
                second=0, microsecond=0,
            )
            if target <= now:
                target += timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            try:
                await self.run_once(publish_backup)
            except Exception:
                continue

    def check_backup_age(self, *, now=None):
        """Alert if no integrity-validated backup is recent enough."""
        now = now or datetime.now(timezone.utc)
        latest = None
        try:
            for item in self.destination.iterdir():
                try:
                    stamp = self._valid_backup(item)
                except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError):
                    continue
                latest = stamp if latest is None or stamp > latest else latest
        except OSError:
            latest = None
        if latest is None or (now - latest).total_seconds() > self.stale_after_seconds:
            self.alert("no recent valid backup")
            return False
        return True

    def _validate_destination(self):
        self._validate_storage_directory(self.destination, "backup destination")
        self._validate_mongo_separation(self.destination)

    @staticmethod
    def _validate_storage_directory(path: Path, label: str):
        absolute = path.absolute()
        for component in (absolute, *absolute.parents):
            if stat.S_ISLNK(component.lstat().st_mode):
                raise ValueError(f"{label} path must not contain symlinks")
        info = absolute.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"{label} must be a real directory")
        if os.name == "posix" and info.st_mode & 0o077:
            raise ValueError(f"{label} must be private (mode 0700)")

    def _validate_mongo_separation(self, path: Path):
        destination = path.resolve()
        mongo_path = self.mongo_data_directory
        if mongo_path is None and os.name == "posix":
            mongo_path = Path("/data/db")
        if mongo_path is not None:
            mongo = mongo_path.resolve()
            if destination == mongo or destination in mongo.parents or mongo in destination.parents:
                raise ValueError("backup destination overlaps the MongoDB data directory")

    def _check_temporary_usage(self):
        total = 0
        directories = []
        seen = set()
        for path in (self.temporary_directory, self.destination):
            self._validate_storage_directory(path, "temporary backup directory")
            self._validate_mongo_separation(path)
            resolved = path.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            directories.append(path)
        for path in directories:
            for item in path.iterdir():
                if not (item.name.endswith(".tmp") or item.name.startswith(".")):
                    continue
                try:
                    info = item.lstat()
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    total += info.st_size
                elif stat.S_ISDIR(info.st_mode) and not stat.S_ISLNK(info.st_mode):
                    for child in item.iterdir():
                        child_info = child.lstat()
                        if stat.S_ISREG(child_info.st_mode):
                            total += child_info.st_size
        remaining = (self.temporary_limit_bytes - total) // 2
        if remaining <= 0:
            raise RuntimeError("temporary backup budget exhausted")
        return remaining

    def _valid_backup(self, directory: Path):
        if directory.parent.resolve() != self.destination.resolve():
            raise ValueError("published backup is outside destination")
        info = directory.lstat()
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("backup must be a real directory")
        manifest_file, archive_file = directory / "manifest.json", directory / "archive.archive"
        if {entry.name for entry in directory.iterdir()} != {
            "archive.archive", "manifest.json"
        }:
            raise ValueError("backup directory contains unknown files")
        if any(p.is_symlink() or not p.is_file() for p in (manifest_file, archive_file)):
            raise ValueError("backup files must be regular files")
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict) or not isinstance(
            manifest.get("created_at_utc"), str
        ):
            raise ValueError("manifest must be a JSON object with a UTC timestamp")
        stamp = datetime.fromisoformat(manifest["created_at_utc"].replace("Z", "+00:00"))
        if stamp.tzinfo is None or stamp.utcoffset() != timedelta(0):
            raise ValueError("manifest timestamp must be UTC")
        required = {
            "created_at_utc", "mongo_version", "tools_version", "database",
            "collections", "run_id", "mode", "size_bytes", "sha256", "validation",
        }
        if set(manifest) != required:
            raise ValueError("manifest does not match the complete published format")
        if (
            not isinstance(manifest["mongo_version"], str)
            or not manifest["mongo_version"].strip()
            or not isinstance(manifest["tools_version"], str)
            or not manifest["tools_version"].strip()
            or not isinstance(manifest["database"], str)
            or not isinstance(manifest["collections"], list)
            or not all(isinstance(value, str) for value in manifest["collections"])
            or manifest["mode"] != "offline"
            or not isinstance(manifest["run_id"], str)
            or not isinstance(manifest["validation"], dict)
            or set(manifest["validation"]) != {"passed", "verifier"}
            or not isinstance(manifest["validation"].get("verifier"), str)
            or not manifest["validation"]["verifier"].strip()
        ):
            raise ValueError("manifest fields are invalid")
        try:
            DumpRequest(
                uri="mongodb://backup@localhost/processed_pdfs",
                database=self.expected_database,
                collections=tuple(manifest["collections"]),
            )
        except (TypeError, ValueError) as error:
            raise ValueError("manifest dump selection is invalid") from error
        if manifest["database"] != self.expected_database:
            raise ValueError("manifest database does not match configured database")
        if (
            not manifest["run_id"]
            or re.fullmatch(r"[A-Za-z0-9_.-]+", manifest["run_id"]) is None
            or re.fullmatch(r"\d+\.\d+(?:\.\d+)?(?:[-+][A-Za-z0-9.-]+)?", manifest["mongo_version"]) is None
            or re.fullmatch(r"\d+\.\d+(?:\.\d+)?(?:[-+][A-Za-z0-9.-]+)?", manifest["tools_version"]) is None
        ):
            raise ValueError("manifest version or run_id is invalid")
        expected_name = (
            "backup-"
            + stamp.isoformat().replace("+00:00", "Z").replace(":", "").replace("-", "")
            + "-"
            + re.sub(r"[^A-Za-z0-9_.-]", "_", manifest["run_id"])
        )
        if directory.name != expected_name:
            raise ValueError("backup directory name is not a publisher-generated name")
        if manifest.get("validation", {}).get("passed") is not True:
            raise ValueError("manifest validation did not pass")
        if (
            isinstance(manifest["size_bytes"], bool)
            or not isinstance(manifest["size_bytes"], int)
            or archive_file.stat().st_size <= 0
            or archive_file.stat().st_size != manifest["size_bytes"]
            or not isinstance(manifest["sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", manifest["sha256"])
        ):
            raise ValueError("archive size does not match manifest")
        digest = hashlib.sha256()
        with archive_file.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != manifest["sha256"]:
            raise ValueError("archive SHA-256 does not match manifest")
        return stamp.astimezone(timezone.utc)

    def _retain_seven(self):
        copies = []
        for item in self.destination.iterdir():
            try:
                if item.is_symlink() or not item.is_dir():
                    continue
                copies.append((self._valid_backup(item), item))
            except (OSError, ValueError, KeyError, TypeError, AttributeError, json.JSONDecodeError):
                continue
        copies.sort(key=lambda pair: (pair[0], pair[1].name), reverse=True)
        for _, old in copies[7:]:
            # Recheck identity and validate immediately before removal.
            if old.is_symlink():
                continue
            self._valid_backup(old)
            for child in old.iterdir():
                if child.is_symlink() or not child.is_file():
                    break
            else:
                (old / "archive.archive").unlink()
                (old / "manifest.json").unlink()
                old.rmdir()
