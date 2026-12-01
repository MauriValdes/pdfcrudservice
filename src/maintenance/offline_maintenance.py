"""Fail-closed orchestration contracts for an operator-controlled offline window.

This module deliberately does not implement host/Docker network isolation. Until
the infrastructure owner supplies and verifies that adapter, production gating
is disabled and no adapter (including a fake) can grant ``safe_to_mutate``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol


class Phase(StrEnum):
    PREFLIGHT = "preflight"
    NETWORK_QUARANTINED = "network_quarantined"
    WRITERS_DRAINED = "writers_drained"
    MONGO_RECOVERED = "mongo_recovered"
    RECONCILE = "reconcile"
    BACKUP = "backup"
    COMPLETE = "complete"
    ABORTED = "aborted"


@dataclass(frozen=True)
class Evidence:
    """Adapter result; simulated evidence is useful for tests, never a proof."""

    operation: str
    verified: bool
    simulated: bool
    details: dict[str, Any] = field(default_factory=dict)


class OfflineAdapter(Protocol):
    """Host/infrastructure contract; implementation belongs to the integration."""

    async def validate_preconditions(self, *, phase: Phase) -> Evidence: ...
    async def preflight(self) -> Evidence: ...
    async def quarantine_network(self) -> Evidence: ...
    async def control_restarts(self) -> Evidence: ...
    async def drain_writers(self) -> Evidence: ...
    async def recover_mongo(self) -> Evidence: ...
    async def wait_mongo_ready(self) -> Evidence: ...
    async def probe_offline_allowed(self) -> Evidence: ...
    async def probe_writer_denied(self) -> Evidence: ...
    async def inspect_connections(self) -> Evidence: ...
    async def validate_window(
        self, *, operation: str, candidate_id: str | None = None
    ) -> Evidence: ...


@dataclass(frozen=True)
class OfflineSettings:
    operation_timeout_seconds: float = 30.0
    total_timeout_seconds: float = 900.0

    def __post_init__(self):
        for name in ("operation_timeout_seconds", "total_timeout_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{name} must be a finite positive number")
            if value <= 0 or not math.isfinite(value):
                raise ValueError(f"{name} must be a finite positive number")

    @classmethod
    def from_maintenance_settings(cls, config=None) -> "OfflineSettings":
        """Bind the environment-backed maintenance timeouts to this controller."""
        if config is None:
            from src.maintenance.maintenance_config import MaintenanceSettings

            config = MaintenanceSettings()
        return cls(
            operation_timeout_seconds=config.offline_operation_timeout_seconds,
            total_timeout_seconds=config.offline_total_timeout_seconds,
        )


@dataclass(frozen=True)
class OfflineResult:
    run_id: str
    phase: Phase
    safe_to_mutate: bool
    reason: str
    window: OfflineWindow | None = None


class ProtocolError(RuntimeError):
    pass


class JournalCorrupt(ProtocolError):
    pass


class OfflineWindow:
    """Ephemeral authorization capability bound to lock, journal, and Docker state."""

    _ACTIONS = {
        "acquire_upload_ownership",
        "finalize_upload",
        "delete_partial",
        "delete_completed_original",
        "confirm_original_cleanup",
    }

    def __init__(
        self,
        adapter: OfflineAdapter,
        lock: FileOperatorLock,
        journal: DurableJournal,
        *,
        run_id: str,
        expires_at: float,
    ):
        self._adapter = adapter
        self._lock = lock
        self._journal = journal
        self._run_id = run_id
        self._expires_at = expires_at
        self._revoked = False

    async def assert_active(self) -> None:
        try:
            self._assert_local_active()
            self._lock.assert_owned()
            self._assert_journal_healthy()
            evidence = await self._adapter.validate_window(operation="assert_active")
            OfflineMaintenance._require_window_evidence(evidence, "assert_active")
            self._assert_local_active()
            self._lock.assert_owned()
            self._assert_journal_healthy()
        except BaseException as error:
            await self._revoke(f"active-window validation failed: {type(error).__name__}")
            if isinstance(error, TimeoutError):
                raise
            raise ProtocolError("offline window authorization was revoked") from error

    async def revalidate(self, candidate, operation: str) -> None:
        try:
            self._assert_local_active()
        except BaseException as error:
            await self._revoke(f"window lease validation failed: {type(error).__name__}")
            raise
        if operation not in self._ACTIONS:
            await self._revoke("unsupported mutation operation")
            raise ProtocolError("offline window operation is not allowlisted")
        candidate_id = getattr(candidate, "candidate_id", None)
        if not isinstance(candidate_id, str) or not candidate_id:
            await self._revoke("candidate identity is unavailable")
            raise ProtocolError("offline window requires an identified candidate")
        try:
            self._lock.assert_owned()
            self._assert_journal_healthy()
            evidence = await self._adapter.validate_window(
                operation=operation, candidate_id=candidate_id
            )
            OfflineMaintenance._require_window_evidence(evidence, operation)
            self._assert_local_active()
            self._lock.assert_owned()
            self._assert_journal_healthy()
        except BaseException as error:
            await self._revoke(f"action revalidation failed: {type(error).__name__}")
            raise ProtocolError("offline window authorization was revoked") from error

    async def close(self) -> None:
        if self._revoked:
            return
        try:
            self._assert_local_active()
            self._lock.assert_owned()
            self._assert_journal_healthy()
            self._journal.append(
                self._run_id, Phase.RECONCILE, "offline_window_closed"
            )
            self._lock.release()
        except BaseException as error:
            await self._revoke(f"window close failed: {type(error).__name__}")
            raise ProtocolError("offline window close failed closed") from error
        self._revoked = True

    async def revoke(self, reason: str = "explicit revocation") -> None:
        """Revoke the capability after an ambiguous action or journal failure."""
        await self._revoke(reason)

    def _assert_local_active(self) -> None:
        if self._revoked:
            raise ProtocolError("offline window is revoked")
        if time.monotonic() >= self._expires_at:
            raise TimeoutError("offline window lease expired")

    def _assert_journal_healthy(self) -> None:
        if self._journal._failed:
            raise ProtocolError("offline window journal is poisoned")
        records = read_journal(self._journal.path)
        window_records = [
            record for record in records
            if record.get("run_id") == self._run_id
            and record.get("event") in {
                "offline_window_opened", "offline_window_closed", "offline_window_revoked"
            }
        ]
        if not window_records or window_records[-1]["event"] != "offline_window_opened":
            raise ProtocolError("offline window journal authorization is absent or revoked")
        opened_sequence = window_records[0]["sequence"]
        if any(
            record.get("sequence", -1) > opened_sequence
            and record.get("event") in {
                "candidate_action_result", "candidate_operation_result"
            }
            and "ambiguous" in str(record.get("outcome", "")).lower()
            for record in records
        ):
            raise ProtocolError("offline reconciliation recorded an ambiguous result")

    async def _revoke(self, reason: str) -> None:
        if self._revoked:
            return
        self._revoked = True
        try:
            self._lock.assert_owned()
            if not self._journal._failed:
                self._journal.append(
                    self._run_id,
                    Phase.RECONCILE,
                    "offline_window_revoked",
                    reason=reason,
                )
            self._lock.retain_for_recovery()
        except BaseException:
            # A failed journal or changed lock must never leave the capability live.
            self._lock.retain_for_recovery()

    async def __aenter__(self):
        await self.assert_active()
        return self

    async def __aexit__(self, *_exc):
        await self.close()


class FileOperatorLock:
    """OS-locked persistent file for cooperating operators; not isolation proof."""

    _MAX_HISTORY_BYTES = 1024 * 1024

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._fd: int | None = None
        self._owner_token: str | None = None
        self._identity: tuple[int, int] | None = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        created = False
        try:
            self._fd = os.open(
                self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600
            )
            created = True
        except FileExistsError:
            self._fd = os.open(self.path, os.O_RDWR)
        try:
            _lock_file(self._fd)
            self._identity = _identity(os.fstat(self._fd))
            os.lseek(self._fd, 0, os.SEEK_SET)
            previous = os.read(self._fd, self._MAX_HISTORY_BYTES + 1)
            state = _read_lock_state(previous)
            if created:
                if previous:
                    raise ProtocolError("new operator lock is not empty")
            elif state is None or state.get("state") != "released":
                raise ProtocolError(
                    "operator lock is incomplete or requires explicit recovery"
                )
            self._owner_token = str(uuid.uuid4())
            self._append_state("active")
        except BaseException:
            self._close_fd()
            raise

    def release(self) -> None:
        if self._fd is None:
            return
        if not self._path_is_owned():
            self._close_fd()
            raise ProtocolError("operator lock owner changed; refusing to unlink")
        try:
            self._append_state("released")
        except BaseException:
            self._poison_history()
            raise
        finally:
            self._close_fd()
            self._owner_token = None
            self._identity = None

    def retain_for_recovery(self) -> None:
        """Append an operator-review marker, then close the descriptor."""
        if self._fd is None:
            return
        try:
            if self._path_is_owned():
                self._append_state("recovery_required")
        finally:
            self._close_fd()

    def _append_state(self, state: str) -> None:
        record = {
            "state": state,
            "owner_token": self._owner_token if state == "active" else None,
            "pid": os.getpid(),
            "timestamp": _now(),
        }
        payload = (
            json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        os.lseek(self._fd, 0, os.SEEK_END)
        _write_all(self._fd, payload)
        os.fsync(self._fd)

    def _poison_history(self) -> None:
        try:
            os.lseek(self._fd, 0, os.SEEK_END)
            _write_all(self._fd, b"!invalid-lock-history!\n")
            os.fsync(self._fd)
        except BaseException:
            pass

    def _close_fd(self) -> None:
        fd, self._fd = self._fd, None
        if fd is not None:
            _unlock_file(fd)
            os.close(fd)

    def assert_owned(self) -> None:
        if self._fd is None or not self._path_is_owned():
            raise ProtocolError("operator lock is not actively owned")

    def _path_is_owned(self) -> bool:
        try:
            before = self.path.stat()
            if self._fd is None or _identity(before) != self._identity:
                return False
            os.lseek(self._fd, 0, os.SEEK_SET)
            state = _read_lock_state(
                os.read(self._fd, self._MAX_HISTORY_BYTES + 1)
            )
            after = self.path.stat()
            return (
                _identity(after) == self._identity
                and state is not None
                and state.get("state") == "active"
                and state.get("owner_token") == self._owner_token
            )
        except (FileNotFoundError, OSError, ValueError, TypeError):
            return False

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *_exc):
        self.release()


class DurableJournal:
    """Append-only JSONL journal with fsync and a verifiable hash chain."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        existing = read_journal(self.path)
        self._sequence = len(existing)
        self._previous_hash = existing[-1]["hash"] if existing else "0" * 64
        self._failed = False

    def append(self, run_id: str, phase: Phase, event: str, **fields) -> None:
        if self._failed:
            raise ProtocolError("journal is poisoned after a prior write failure")
        record = {
            "sequence": self._sequence,
            "run_id": run_id,
            "timestamp": _now(),
            "phase": phase.value,
            "event": event,
            "previous_hash": self._previous_hash,
            **fields,
        }
        canonical = json.dumps(record, sort_keys=True, separators=(",", ":"))
        record["hash"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        encoded = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")
        fd = os.open(self.path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        try:
            starting_size = os.fstat(fd).st_size
        except BaseException:
            try:
                os.close(fd)
            finally:
                self._failed = True
            raise
        failure: BaseException | None = None
        try:
            _write_all(fd, encoded.encode("utf-8"))
            os.fsync(fd)
        except BaseException as error:
            failure = error
            self._failed = True
            try:
                os.ftruncate(fd, starting_size)
                os.fsync(fd)
            except BaseException:
                # Existing operation_started records remain the conservative
                # recovery evidence if rollback itself cannot be made durable.
                pass
        try:
            os.close(fd)
        except BaseException as error:
            self._failed = True
            if failure is None:
                failure = error
        if failure is not None:
            raise ProtocolError("durable journal append failed") from failure
        self._sequence += 1
        self._previous_hash = record["hash"]


def read_journal(path: str | Path) -> list[dict[str, Any]]:
    """Read and validate journal; malformed or edited records fail closed."""
    source = Path(path)
    if not source.exists():
        return []
    records = []
    previous_hash = "0" * 64
    try:
        content = source.read_bytes()
        if content and not content.endswith(b"\n"):
            raise JournalCorrupt("journal has an incomplete final record")
        lines = content.decode("utf-8").splitlines()
        for sequence, line in enumerate(lines):
            record = json.loads(line)
            digest = record.pop("hash")
            if (
                record.get("sequence") != sequence
                or record.get("previous_hash") != previous_hash
                or hashlib.sha256(
                    json.dumps(record, sort_keys=True, separators=(",", ":")).encode(
                        "utf-8"
                    )
                ).hexdigest()
                != digest
            ):
                raise JournalCorrupt("journal hash chain validation failed")
            record["hash"] = digest
            previous_hash = digest
            records.append(record)
    except JournalCorrupt:
        raise
    except Exception as error:
        raise JournalCorrupt("journal cannot be parsed or is incomplete") from error
    return records


class OfflineMaintenance:
    """Run the drain/recovery preflight; never resumes a prior destructive action."""

    def __init__(
        self,
        adapter: OfflineAdapter,
        *,
        journal_path: str | Path,
        lock_path: str | Path,
        settings: OfflineSettings | None = None,
    ):
        self.adapter = adapter
        self.journal_path = Path(journal_path)
        self.lock_path = Path(lock_path)
        self.settings = settings or OfflineSettings.from_maintenance_settings()

    async def run(self) -> OfflineResult:
        run_id = str(uuid.uuid4())
        phase = Phase.PREFLIGHT
        safe = False
        reason = "preflight did not complete"
        journal: DurableJournal | None = None
        lock = FileOperatorLock(self.lock_path)
        deadline = time.monotonic() + self.settings.total_timeout_seconds
        evidence: list[Evidence] = []
        self._retain_lock = False
        window: OfflineWindow | None = None
        try:
            lock.acquire()
            journal = DurableJournal(self.journal_path)
            old = read_journal(self.journal_path)
            # An earlier run is informational only. This invocation starts from
            # preflight and never replays an operation from journal state.
            journal.append(
                run_id,
                phase,
                "run_started",
                prior_run_present=bool(old),
                prior_run_requires_fresh_preflight=bool(old),
            )
            evidence.append(
                await self._step(
                    "preflight", phase, deadline, journal, run_id, lock=lock
                )
            )

            phase = Phase.NETWORK_QUARANTINED
            evidence.append(
                await self._step(
                    "quarantine_network",
                    phase,
                    deadline,
                    journal,
                    run_id,
                    lock=lock,
                )
            )
            evidence.append(
                await self._step(
                    "control_restarts", phase, deadline, journal, run_id, lock=lock
                )
            )
            try:
                journal.append(run_id, phase, "phase_completed")
            except BaseException:
                self._retain_lock = True
                raise

            phase = Phase.WRITERS_DRAINED
            evidence.append(
                await self._step(
                    "drain_writers", phase, deadline, journal, run_id, lock=lock
                )
            )
            try:
                journal.append(run_id, phase, "phase_completed")
            except BaseException:
                self._retain_lock = True
                raise

            phase = Phase.MONGO_RECOVERED
            evidence.append(
                await self._step(
                    "recover_mongo", phase, deadline, journal, run_id, lock=lock
                )
            )
            evidence.append(
                await self._step(
                    "wait_mongo_ready", phase, deadline, journal, run_id, lock=lock
                )
            )
            try:
                journal.append(run_id, phase, "phase_completed")
            except BaseException:
                self._retain_lock = True
                raise

            # Probes and a final connection census are mandatory; Mongo
            # currentOp/sessions alone are never used as isolation evidence.
            for method in (
                "probe_offline_allowed",
                "probe_writer_denied",
                "inspect_connections",
            ):
                result = await self._step(
                    method, phase, deadline, journal, run_id, lock=lock
                )
                if method == "inspect_connections" and result.details.get(
                    "unexpected_connections", True
                ):
                    raise ProtocolError("unexpected writer connection observed")
                evidence.append(result)

            if any(item.simulated for item in evidence):
                phase = Phase.ABORTED
                reason = "simulated evidence cannot authorize an offline window"
                try:
                    journal.append(
                        run_id, phase, "gate_denied", reason=reason, safe_to_mutate=False
                    )
                except BaseException:
                    self._retain_lock = True
                    raise
            else:
                try:
                    final = await self._call(
                        "validate_window", deadline, operation="open"
                    )
                    self._require_window_evidence(final, "open")
                except BaseException:
                    self._retain_lock = True
                    raise
                try:
                    journal.append(
                        run_id,
                        Phase.RECONCILE,
                        "offline_window_opened",
                        expires_after_seconds=self.settings.total_timeout_seconds,
                    )
                except BaseException:
                    self._retain_lock = True
                    raise
                window = OfflineWindow(
                    self.adapter,
                    lock,
                    journal,
                    run_id=run_id,
                    expires_at=time.monotonic() + self.settings.total_timeout_seconds,
                )
                phase = Phase.RECONCILE
                reason = "exclusive offline window active"
        except BaseException as error:
            safe = False
            phase = Phase.ABORTED
            reason = f"aborted closed: {type(error).__name__}"
            if journal is not None:
                try:
                    journal.append(
                        run_id,
                        phase,
                        "run_aborted",
                        reason=reason,
                        safe_to_mutate=False,
                    )
                except BaseException:
                    pass
            if isinstance(error, (KeyboardInterrupt, SystemExit, asyncio.CancelledError)):
                raise
        finally:
            if self._retain_lock:
                try:
                    lock.retain_for_recovery()
                except BaseException:
                    safe = False
                    phase = Phase.ABORTED
                    reason = "aborted closed: recovery lock marker could not be persisted"
            elif window is None:
                try:
                    lock.release()
                except BaseException:
                    safe = False
                    phase = Phase.ABORTED
                    reason = "aborted closed: operator lock release/ownership failed"
        return OfflineResult(run_id, phase, safe, reason, window)

    async def _step(
        self, method, phase, deadline, journal, run_id, *, lock, call_kwargs=None
    ):
        lock.assert_owned()
        if method != "validate_preconditions":
            await self._step(
                "validate_preconditions",
                phase,
                deadline,
                journal,
                run_id,
                lock=lock,
                call_kwargs={"phase": phase},
            )
        lock.assert_owned()
        journal.append(run_id, phase, "operation_started", operation=method)
        try:
            lock.assert_owned()
            result = await self._call(method, deadline, **(call_kwargs or {}))
            self._require_verified(result, expected_operation=method)
            self._require_operation_evidence(
                result,
                expected_operation=method,
                expected_phase=phase,
            )
        except BaseException as error:
            # A timeout/cancellation/transport error may follow a committed
            # external action. Record uncertainty; the next run still starts
            # from preflight and must never infer completion from this record.
            try:
                journal.append(
                    run_id,
                    phase,
                    "operation_outcome_ambiguous",
                    operation=method,
                    error_type=type(error).__name__,
                )
            except BaseException:
                pass
            if method != "validate_preconditions" and (
                isinstance(
                    error,
                    (
                        asyncio.CancelledError,
                        TimeoutError,
                        KeyboardInterrupt,
                        SystemExit,
                    ),
                )
                or "Ambiguous" in type(error).__name__
            ):
                # A Docker request can have committed even when its Python task
                # terminates with an exception or an ambiguous transport result.
                self._retain_lock = True
            raise
        try:
            journal.append(
                run_id,
                phase,
                "operation_completed",
                operation=method,
                verified=result.verified,
                simulated=result.simulated,
            )
        except BaseException:
            self._retain_lock = True
            raise
        return result

    @staticmethod
    def _require_operation_evidence(
        evidence: Evidence, *, expected_operation: str, expected_phase: Phase
    ):
        if evidence.operation != expected_operation:
            raise ProtocolError(
                f"evidence operation mismatch: requested {expected_operation}, "
                f"received {evidence.operation!r}"
            )
        required_details = {
            "validate_preconditions": ("preconditions_valid",),
            "preflight": ("writer_inventory_complete",),
            "quarantine_network": (
                "all_writer_routes_blocked",
                "existing_sessions_blocked",
                "external_writers_enumerated",
            ),
            "control_restarts": ("writer_restarts_disabled",),
            "drain_writers": ("writers_drained",),
            "recover_mongo": ("journal_recovered", "same_volume", "writers_absent"),
            "wait_mongo_ready": ("mongo_ready",),
            "probe_offline_allowed": ("connection_allowed",),
            "probe_writer_denied": (
                "connection_denied",
                "stopped_writer_endpoints_absent",
            ),
            "inspect_connections": ("unexpected_connections",),
            "validate_window": (
                "window_valid",
                "resource_identities_valid",
                "topology_valid",
                "mongo_ip_current",
                "writers_absent",
                "restart_policies_disabled",
            ),
        }
        if expected_operation not in required_details:
            raise ProtocolError(f"unknown evidence operation: {expected_operation}")
        missing = []
        for name in required_details[expected_operation]:
            if type(evidence.details.get(name)) is not bool:
                missing.append(name)
            elif evidence.details[name] is not True:
                if not (
                    expected_operation == "inspect_connections"
                    and name == "unexpected_connections"
                    and evidence.details[name] is False
                ):
                    missing.append(name)
        if (
            expected_operation == "validate_preconditions"
            and evidence.details.get("phase") != expected_phase.value
        ):
            missing.append("phase")
        if missing:
            raise ProtocolError(
                f"required evidence fields missing for {expected_operation}: "
                + ", ".join(missing)
            )

    async def _call(self, method, deadline, **kwargs):
        if method not in {
            "validate_preconditions",
            "preflight",
            "quarantine_network",
            "control_restarts",
            "drain_writers",
            "recover_mongo",
            "wait_mongo_ready",
            "probe_offline_allowed",
            "probe_writer_denied",
            "inspect_connections",
            "validate_window",
        }:
            raise ProtocolError(f"unknown offline operation: {method}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("offline maintenance total timeout exceeded")
        started = time.monotonic()
        call_deadline = min(
            deadline, started + self.settings.operation_timeout_seconds
        )
        timeout = max(0.0, call_deadline - started)
        operation = getattr(self.adapter, method)
        task = asyncio.create_task(operation(**kwargs))
        try:
            done, _ = await asyncio.wait({task}, timeout=timeout)
            if task not in done or time.monotonic() >= call_deadline:
                task.cancel()
                await asyncio.sleep(0)
                # Even an already-finished task may have committed an external
                # Docker mutation before its result was observed.
                self._retain_lock = True
                task.add_done_callback(_consume_task_result)
                raise TimeoutError(f"offline operation timed out: {method}")
            result = task.result()
        except asyncio.CancelledError:
            task.cancel()
            await asyncio.sleep(0)
            if not task.done():
                self._retain_lock = True
            task.add_done_callback(_consume_task_result)
            raise
        if not isinstance(result, Evidence):
            raise ProtocolError(f"{method} returned no typed evidence")
        return result

    @staticmethod
    def _require_window_evidence(evidence: Evidence, operation: str) -> None:
        if (
            not isinstance(evidence, Evidence)
            or evidence.operation != "validate_window"
            or evidence.verified is not True
            or evidence.simulated is not False
            or evidence.details.get("operation") != operation
        ):
            raise ProtocolError("offline window revalidation evidence is invalid")
        required = (
            "window_valid",
            "resource_identities_valid",
            "topology_valid",
            "mongo_ip_current",
            "writers_absent",
            "restart_policies_disabled",
        )
        if any(evidence.details.get(name) is not True for name in required):
            raise ProtocolError("offline window revalidation failed closed")

    def _require_verified(self, evidence: Evidence, *, expected_operation: str):
        if not isinstance(evidence, Evidence):
            raise ProtocolError(f"{expected_operation} returned no typed evidence")
        if type(evidence.verified) is not bool or type(evidence.simulated) is not bool:
            raise ProtocolError(
                f"{expected_operation} evidence flags must be strict booleans"
            )
        if not evidence.verified:
            raise ProtocolError(f"required evidence not verified: {evidence.operation}")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        try:
            written = os.write(fd, view)
        except InterruptedError:
            continue
        if written <= 0:
            raise OSError("short write made no progress")
        view = view[written:]


def _identity(stat_result) -> tuple[int, int]:
    return stat_result.st_dev, stat_result.st_ino


def _read_lock_state(content: bytes) -> dict[str, Any] | None:
    if (
        not content
        or len(content) > FileOperatorLock._MAX_HISTORY_BYTES
        or not content.endswith(b"\n")
    ):
        return None
    try:
        records = [json.loads(line) for line in content.splitlines()]
    except (ValueError, UnicodeDecodeError):
        return None
    required = {"state", "owner_token", "pid", "timestamp"}
    if (
        not records
        or not isinstance(records[0], dict)
        or records[0].get("state") != "active"
    ):
        return None
    for record in records:
        if (
            not isinstance(record, dict)
            or set(record) != required
            or record.get("state")
            not in {"active", "released", "recovery_required"}
            or type(record.get("pid")) is not int
            or record["pid"] <= 0
            or not isinstance(record.get("timestamp"), str)
        ):
            return None
        try:
            timestamp = datetime.fromisoformat(record["timestamp"])
        except ValueError:
            return None
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            return None
        if record["state"] == "active":
            if not isinstance(record["owner_token"], str) or not record["owner_token"]:
                return None
        elif record["owner_token"] is not None:
            return None
    for previous, current in zip(records, records[1:]):
        if previous["state"] not in {"active", "released"} or current[
            "state"
        ] not in {"active", "released", "recovery_required"}:
            return None
        if previous["state"] == "active" and current["state"] not in {
            "released",
            "recovery_required",
        }:
            return None
        if previous["state"] == "released" and current["state"] != "active":
            return None
    return records[-1]


def _lock_file(fd: int) -> None:
    try:
        if sys.platform == "win32":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except (OSError, BlockingIOError) as error:
        raise ProtocolError("operator lock is occupied") from error


def _unlock_file(fd: int) -> None:
    try:
        if sys.platform == "win32":
            import msvcrt

            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass


def _consume_task_result(task: asyncio.Task) -> None:
    """Prevent detached adapter exceptions after timeout/cancellation."""
    if task.cancelled():
        return
    try:
        task.exception()
    except BaseException:
        pass
