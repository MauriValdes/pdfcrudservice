"""Fail-closed offline maintenance protocol tests (fakes are never proof)."""

import asyncio
import json
import time

import pytest

from src.maintenance import offline_maintenance as offline_module
from src.maintenance.offline_maintenance import (
    Evidence,
    FileOperatorLock,
    JournalCorrupt,
    OfflineMaintenance,
    OfflineSettings,
    OfflineWindow,
    DurableJournal,
    Phase,
    ProtocolError,
    read_journal,
)


class WindowEvidenceTestAdapter:
    async def validate_window(self, *, operation, candidate_id=None):
        return Evidence(
            "validate_window", True, False,
            {
                "operation": operation,
                "window_valid": True,
                "resource_identities_valid": True,
                "topology_valid": True,
                "mongo_ip_current": True,
                "writers_absent": True,
                "restart_policies_disabled": True,
            },
        )


def _real_window(tmp_path, *, expires_at=None):
    run_id = "window-test"
    journal = DurableJournal(tmp_path / "window.jsonl")
    lock = FileOperatorLock(tmp_path / "window.lock")
    lock.acquire()
    journal.append(run_id, Phase.RECONCILE, "offline_window_opened")
    window = OfflineWindow(
        WindowEvidenceTestAdapter(), lock, journal, run_id=run_id,
        expires_at=expires_at or time.monotonic() + 10,
    )
    return window, lock


class FakeAdapter:
    def __init__(self, *, failure=None, simulated=True, unexpected=False):
        self.failure = failure
        self.simulated = simulated
        self.unexpected = unexpected
        self.calls = []

    async def _result(self, operation):
        self.calls.append(operation)
        if self.failure == operation:
            raise RuntimeError(f"injected failure: {operation}")
        required_details = {
            "validate_preconditions": {"preconditions_valid": True},
            "preflight": {"writer_inventory_complete": True},
            "quarantine_network": {
                "all_writer_routes_blocked": True,
                "existing_sessions_blocked": True,
                "external_writers_enumerated": True,
            },
            "control_restarts": {"writer_restarts_disabled": True},
            "drain_writers": {"writers_drained": True},
            "recover_mongo": {
                "journal_recovered": True,
                "same_volume": True,
                "writers_absent": True,
            },
            "wait_mongo_ready": {"mongo_ready": True},
            "probe_offline_allowed": {"connection_allowed": True},
            "probe_writer_denied": {
                "connection_denied": True,
                "stopped_writer_endpoints_absent": True,
            },
        }
        return Evidence(
            operation,
            verified=True,
            simulated=self.simulated,
            details={
                **required_details.get(operation, {}),
                **(
                    {"unexpected_connections": self.unexpected}
                    if operation == "inspect_connections"
                    else {}
                ),
            },
        )

    async def validate_preconditions(self, *, phase):
        result = await self._result("validate_preconditions")
        return Evidence(
            result.operation,
            result.verified,
            result.simulated,
            {**result.details, "phase": phase.value},
        )

    async def preflight(self):
        return await self._result("preflight")

    async def quarantine_network(self):
        return await self._result("quarantine_network")

    async def control_restarts(self):
        return await self._result("control_restarts")

    async def drain_writers(self):
        return await self._result("drain_writers")

    async def recover_mongo(self):
        return await self._result("recover_mongo")

    async def wait_mongo_ready(self):
        return await self._result("wait_mongo_ready")

    async def probe_offline_allowed(self):
        return await self._result("probe_offline_allowed")

    async def probe_writer_denied(self):
        return await self._result("probe_writer_denied")

    async def inspect_connections(self):
        return await self._result("inspect_connections")


def test_fake_evidence_never_grants_safe_to_mutate(tmp_path):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(simulated=True),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert result.safe_to_mutate is False


def test_production_gate_stays_closed_until_6_9_1_is_integrated(tmp_path):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    # The gate is not configurable in this unit, even for real-looking evidence.
    assert result.safe_to_mutate is False


def test_simulated_evidence_never_grants_gate(tmp_path):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(simulated=True),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate


def test_even_complete_real_looking_evidence_never_opens_production_gate(tmp_path):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(simulated=False),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
            settings=OfflineSettings(),
        ).run()
    )
    assert result.safe_to_mutate is False
    assert not hasattr(result, "authorization")


def test_configurable_production_gate_is_not_a_supported_setting():
    with pytest.raises(TypeError, match="production_gate_enabled"):
        OfflineSettings(production_gate_enabled=True)


def test_failed_phase_aborts_closed_and_journals_failure(tmp_path):
    adapter = FakeAdapter(failure="recover_mongo")
    result = asyncio.run(
        OfflineMaintenance(
            adapter,
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert result.safe_to_mutate is False
    assert "recover_mongo" in adapter.calls
    assert read_journal(tmp_path / "journal.jsonl")[-1]["phase"] == "aborted"


def test_completed_ambiguous_adapter_failure_retains_lock_for_recovery(tmp_path):
    class AmbiguousDockerOperation(RuntimeError):
        pass

    class AmbiguousAdapter(FakeAdapter):
        async def drain_writers(self):
            raise AmbiguousDockerOperation("external request outcome unknown")

    result = asyncio.run(
        OfflineMaintenance(
            AmbiguousAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    with pytest.raises(ProtocolError, match="explicit recovery"):
        FileOperatorLock(tmp_path / "operator.lock").acquire()


@pytest.mark.parametrize(
    "operation",
    [
        "preflight",
        "quarantine_network",
        "control_restarts",
        "drain_writers",
        "recover_mongo",
        "wait_mongo_ready",
        "probe_offline_allowed",
        "probe_writer_denied",
        "inspect_connections",
    ],
)
def test_any_gate_operation_failure_aborts_closed(tmp_path, operation):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(failure=operation),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert result.safe_to_mutate is False


def test_lock_is_exclusive_and_released(tmp_path):
    path = tmp_path / "operator.lock"
    lock = FileOperatorLock(path)
    lock.acquire()
    with pytest.raises(ProtocolError, match="lock"):
        FileOperatorLock(path).acquire()
    lock.release()
    assert path.exists()
    replacement = FileOperatorLock(path)
    replacement.acquire()
    replacement.release()


def test_explicit_recovery_reviews_journal_preserves_lock_history_and_requires_fresh_preflight(
    tmp_path,
):
    lock_path = tmp_path / "operator.lock"
    journal_path = tmp_path / "journal.jsonl"
    journal = DurableJournal(journal_path)
    journal.append("interrupted-run", Phase.RECONCILE, "run_started")
    journal.append("interrupted-run", Phase.RECONCILE, "offline_window_opened")
    journal.append("interrupted-run", Phase.RECONCILE, "offline_window_revoked")
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    lock.bind_recovery_context(journal_path, "interrupted-run")
    lock.retain_for_recovery()

    FileOperatorLock.recover_explicitly(
        lock_path,
        journal_path,
        operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
    )
    lock_history = [
        json.loads(line) for line in lock_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [item["state"] for item in lock_history] == [
        "active", "recovery_required", "released"
    ]
    assert read_journal(journal_path)[-1]["event"] == "operator_lock_recovery_approved"

    adapter = FakeAdapter(simulated=True)
    result = asyncio.run(
        OfflineMaintenance(
            adapter,
            journal_path=journal_path,
            lock_path=lock_path,
            settings=OfflineSettings(total_timeout_seconds=5),
        ).run()
    )
    assert result.safe_to_mutate is False
    assert "preflight" in adapter.calls


def test_explicit_recovery_rejects_unmatched_journal_intent(tmp_path):
    lock_path = tmp_path / "operator.lock"
    journal_path = tmp_path / "journal.jsonl"
    journal = DurableJournal(journal_path)
    journal.append(
        "interrupted-run", Phase.RECONCILE, "run_started"
    )
    journal.append(
        "interrupted-run",
        Phase.RECONCILE,
        "candidate_action_intent",
        candidate_id="candidate-1",
        action="delete_partial",
        operation="delete_partial",
    )
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    lock.bind_recovery_context(journal_path, "interrupted-run")
    lock.retain_for_recovery()

    with pytest.raises(ProtocolError, match="without a durable terminal"):
        FileOperatorLock.recover_explicitly(
            lock_path,
            journal_path,
            operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
        )
    with pytest.raises(ProtocolError, match="explicit recovery"):
        FileOperatorLock(lock_path).acquire()


def test_explicit_recovery_rejects_unfinished_backup_dump_and_retains_lock(tmp_path):
    lock_path = tmp_path / "operator.lock"
    journal_path = tmp_path / "journal.jsonl"
    journal = DurableJournal(journal_path)
    journal.append("interrupted-run", Phase.RECONCILE, "run_started")
    journal.append(
        "interrupted-run",
        Phase.BACKUP,
        "backup_dump_started",
        temporary_name="mongo-dump-pending.archive.tmp",
    )
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    lock.bind_recovery_context(journal_path, "interrupted-run")
    lock.retain_for_recovery()

    with pytest.raises(ProtocolError, match="without a durable terminal"):
        FileOperatorLock.recover_explicitly(
            lock_path,
            journal_path,
            operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
        )
    with pytest.raises(ProtocolError, match="explicit recovery"):
        FileOperatorLock(lock_path).acquire()


def test_explicit_recovery_rejects_journal_not_bound_to_lock_and_run(tmp_path):
    lock_path = tmp_path / "operator.lock"
    journal_path = tmp_path / "interrupted.jsonl"
    foreign_path = tmp_path / "foreign.jsonl"
    journal = DurableJournal(journal_path)
    journal.append("interrupted-run", Phase.RECONCILE, "run_started")
    journal.append("interrupted-run", Phase.RECONCILE, "offline_window_revoked")
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    lock.bind_recovery_context(journal_path, "interrupted-run")
    lock.retain_for_recovery()

    foreign = DurableJournal(foreign_path)
    foreign.append("interrupted-run", Phase.RECONCILE, "run_started")
    with pytest.raises(ProtocolError, match="journal path does not match"):
        FileOperatorLock.recover_explicitly(
            lock_path,
            foreign_path,
            operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
        )

    journal_path.unlink()
    unrelated = DurableJournal(journal_path)
    unrelated.append("different-run", Phase.RECONCILE, "run_started")
    with pytest.raises(ProtocolError, match="does not match the interrupted execution"):
        FileOperatorLock.recover_explicitly(
            lock_path,
            journal_path,
            operator_confirmation=FileOperatorLock.RECOVERY_CONFIRMATION,
        )
    assert json.loads(lock_path.read_text(encoding="utf-8").splitlines()[-1])[
        "state"
    ] == "recovery_required"


@pytest.mark.asyncio
async def test_real_window_close_waits_for_inflight_action(tmp_path):
    window, lock = _real_window(tmp_path)
    action_lock = window.serialize_actions()
    await action_lock.acquire()
    closing = asyncio.create_task(window.close())
    await asyncio.sleep(0)
    assert not closing.done()
    with pytest.raises(ProtocolError, match="lock"):
        FileOperatorLock(tmp_path / "window.lock").acquire()
    action_lock.release()
    await closing
    assert not lock._path_is_owned()
    assert read_journal(tmp_path / "window.jsonl")[-1]["event"] == "offline_window_closed"


@pytest.mark.asyncio
async def test_real_window_expiration_revokes_and_retains_lock(tmp_path):
    window, _ = _real_window(tmp_path, expires_at=time.monotonic() - 1)
    with pytest.raises(TimeoutError):
        await window.assert_active()
    assert window._revoked
    with pytest.raises(ProtocolError, match="revoked"):
        await window.assert_active()
    with pytest.raises(ProtocolError, match="explicit recovery"):
        FileOperatorLock(tmp_path / "window.lock").acquire()
    assert read_journal(tmp_path / "window.jsonl")[-1]["event"] == "offline_window_revoked"


@pytest.mark.asyncio
async def test_window_timeout_does_not_wait_for_noncooperative_action(tmp_path):
    from src.maintenance.offline_reconciliation import OfflineReconciler

    window, _ = _real_window(tmp_path, expires_at=time.monotonic() + 0.03)
    reconciler = object.__new__(OfflineReconciler)
    reconciler.window = window
    entered = asyncio.Event()
    finish = asyncio.Event()

    async def noncooperative(*_args):
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await finish.wait()

    reconciler._execute_approved = noncooperative
    with pytest.raises(TimeoutError):
        await reconciler._within_window(None, None, None)
    assert entered.is_set()
    assert window._revoked
    with pytest.raises(ProtocolError, match="revoked"):
        await window.assert_active()
    with pytest.raises(ProtocolError, match="explicit recovery"):
        FileOperatorLock(tmp_path / "window.lock").acquire()
    finish.set()
    await asyncio.sleep(0)


def test_timeout_and_total_window_fail_closed(tmp_path):
    class SlowAdapter(FakeAdapter):
        async def preflight(self):
            await asyncio.sleep(0.05)
            return await self._result("preflight")

    result = asyncio.run(
        OfflineMaintenance(
            SlowAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
            settings=OfflineSettings(operation_timeout_seconds=0.005),
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate


def test_total_window_timeout_fails_closed(tmp_path):
    class SlowAdapter(FakeAdapter):
        async def preflight(self):
            await asyncio.sleep(0.05)
            return await self._result("preflight")

    result = asyncio.run(
        OfflineMaintenance(
            SlowAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
            settings=OfflineSettings(total_timeout_seconds=0.005),
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate


@pytest.mark.asyncio
async def test_controller_interruption_requires_explicit_lock_recovery(tmp_path):
    entered = asyncio.Event()

    class InterruptedAdapter(FakeAdapter):
        async def drain_writers(self):
            entered.set()
            await asyncio.Event().wait()

    runner = OfflineMaintenance(
        InterruptedAdapter(),
        journal_path=tmp_path / "journal.jsonl",
        lock_path=tmp_path / "operator.lock",
    )
    task = asyncio.create_task(runner.run())
    await asyncio.wait_for(entered.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert read_journal(tmp_path / "journal.jsonl")[-1]["phase"] == "aborted"
    assert (tmp_path / "operator.lock").exists()
    next_operator = FileOperatorLock(tmp_path / "operator.lock")
    with pytest.raises(ProtocolError, match="explicit recovery"):
        next_operator.acquire()


@pytest.mark.asyncio
async def test_late_adapter_result_after_timeout_cannot_authorize_or_continue(tmp_path):
    cancelled = asyncio.Event()
    finish_late = asyncio.Event()

    class CancellationIgnoringAdapter(FakeAdapter):
        async def preflight(self):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await finish_late.wait()
                return await self._result("preflight")

    adapter = CancellationIgnoringAdapter()
    runner = OfflineMaintenance(
        adapter,
        journal_path=tmp_path / "journal.jsonl",
        lock_path=tmp_path / "operator.lock",
        settings=OfflineSettings(operation_timeout_seconds=0.01),
    )
    result = await runner.run()
    assert result.phase is Phase.ABORTED
    assert result.safe_to_mutate is False
    assert adapter.calls == ["validate_preconditions"]
    await asyncio.sleep(0)
    assert cancelled.is_set()
    assert (tmp_path / "operator.lock").exists()
    with pytest.raises(ProtocolError, match="lock"):
        FileOperatorLock(tmp_path / "operator.lock").acquire()
    state = [
        json.loads(line)
        for line in (tmp_path / "operator.lock").read_text(encoding="utf-8").splitlines()
    ]
    assert state[-1]["state"] == "recovery_required"
    finish_late.set()
    await asyncio.sleep(0)
    # Even after the detached operation finishes, recovery is operator-controlled.
    assert (tmp_path / "operator.lock").exists()


def test_unexpected_writer_connection_aborts(tmp_path):
    result = asyncio.run(
        OfflineMaintenance(
            FakeAdapter(unexpected=True),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate


@pytest.mark.parametrize(
    ("requested", "returned"),
    [
        ("preflight", "probe_offline_allowed"),
        ("preflight", "unknown_operation"),
        ("validate_preconditions", "preflight"),
    ],
)
def test_evidence_operation_must_match_requested_known_operation(
    tmp_path, requested, returned
):
    class MismatchedAdapter(FakeAdapter):
        async def preflight(self):
            return Evidence(returned, True, True, {"writer_inventory_complete": True})

        async def validate_preconditions(self, *, phase):
            return Evidence(
                returned,
                True,
                True,
                {"preconditions_valid": True, "phase": phase.value},
            )

    result = asyncio.run(
        OfflineMaintenance(
            MismatchedAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate
    calls = read_journal(tmp_path / "journal.jsonl")
    assert calls[-1]["event"] == "run_aborted"
    if requested == "validate_preconditions":
        assert not any(record.get("operation") == "preflight" for record in calls)


@pytest.mark.parametrize(
    ("operation", "field", "invalid"),
    [
        ("preflight", "writer_inventory_complete", 1),
        ("preflight", "writer_inventory_complete", "true"),
        ("validate_preconditions", "preconditions_valid", 1),
        ("inspect_connections", "unexpected_connections", 0),
        ("inspect_connections", "unexpected_connections", "false"),
    ],
)
def test_evidence_fields_require_strict_boolean_values(
    tmp_path, operation, field, invalid
):
    class InvalidDetailsAdapter(FakeAdapter):
        async def _result(self, operation_name):
            result = await super()._result(operation_name)
            if operation_name == operation:
                details = dict(result.details)
                details[field] = invalid
                return Evidence(
                    result.operation,
                    result.verified,
                    result.simulated,
                    details,
                )
            return result

    result = asyncio.run(
        OfflineMaintenance(
            InvalidDetailsAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate
    assert read_journal(tmp_path / "journal.jsonl")[-1]["event"] == "run_aborted"


@pytest.mark.parametrize(
    ("verified", "simulated"),
    [(1, False), (True, 0), (True, "false")],
)
def test_evidence_flags_must_be_actual_booleans(tmp_path, verified, simulated):
    class InvalidFlagAdapter(FakeAdapter):
        async def preflight(self):
            return Evidence(
                "preflight", verified=verified, simulated=simulated,
                details={"writer_inventory_complete": True},
            )

    result = asyncio.run(
        OfflineMaintenance(
            InvalidFlagAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate
    assert read_journal(tmp_path / "journal.jsonl")[-1]["event"] == "run_aborted"


def test_precondition_evidence_must_match_current_phase(tmp_path):
    class StalePreconditionAdapter(FakeAdapter):
        async def validate_preconditions(self, *, phase):
            result = await self._result("validate_preconditions")
            return Evidence(
                result.operation,
                result.verified,
                result.simulated,
                {**result.details, "phase": Phase.PREFLIGHT.value},
            )

    result = asyncio.run(
        OfflineMaintenance(
            StalePreconditionAdapter(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert read_journal(tmp_path / "journal.jsonl")[-1]["event"] == "run_aborted"


def test_journal_requires_explicit_false_connection_census(tmp_path):
    class MissingCensus(FakeAdapter):
        async def inspect_connections(self):
            return Evidence("inspect_connections", True, True, {})

    result = asyncio.run(
        OfflineMaintenance(
            MissingCensus(),
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert not result.safe_to_mutate


def test_interrupted_journal_requires_fresh_preflight_and_never_resumes_action(tmp_path):
    journal = tmp_path / "journal.jsonl"
    journal.write_text("", encoding="utf-8")
    first = FakeAdapter(failure="drain_writers")
    asyncio.run(
        OfflineMaintenance(
            first, journal_path=journal, lock_path=tmp_path / "lock"
        ).run()
    )
    second = FakeAdapter()
    result = asyncio.run(
        OfflineMaintenance(
            second, journal_path=journal, lock_path=tmp_path / "lock"
        ).run()
    )
    assert second.calls[:2] == ["validate_preconditions", "preflight"]
    assert result.safe_to_mutate is False
    assert second.calls.count("preflight") == 1


def test_hash_chain_corruption_is_rejected(tmp_path):
    journal = tmp_path / "journal.jsonl"
    asyncio.run(
        OfflineMaintenance(
            FakeAdapter(failure="preflight"),
            journal_path=journal,
            lock_path=tmp_path / "lock",
        ).run()
    )
    lines = journal.read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["phase"] = "complete"
    lines[0] = json.dumps(record)
    journal.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(JournalCorrupt):
        read_journal(journal)


def test_journal_rejects_valid_json_without_record_terminator(tmp_path):
    journal = tmp_path / "journal.jsonl"
    asyncio.run(
        OfflineMaintenance(
            FakeAdapter(failure="preflight"),
            journal_path=journal,
            lock_path=tmp_path / "lock",
        ).run()
    )
    journal.write_bytes(journal.read_bytes().rstrip(b"\n"))
    with pytest.raises(JournalCorrupt, match="incomplete"):
        read_journal(journal)


def test_short_writes_are_completed_before_fsync(tmp_path, monkeypatch):
    actual_write = offline_module.os.write
    chunks = []

    def short_write(fd, data):
        piece = data[: max(1, len(data) // 3)]
        chunks.append(len(piece))
        return actual_write(fd, piece)

    monkeypatch.setattr(offline_module.os, "write", short_write)
    journal = offline_module.DurableJournal(tmp_path / "journal.jsonl")
    journal.append("run", Phase.PREFLIGHT, "test")
    assert len(chunks) > 1
    assert read_journal(tmp_path / "journal.jsonl")[0]["event"] == "test"


def test_journal_fsync_failure_prevents_all_external_adapter_calls(tmp_path, monkeypatch):
    fsync = offline_module.os.fsync
    count = 0

    def fail_journal_fsync(fd):
        nonlocal count
        count += 1
        if count == 2:  # lock fsync succeeds; durable run_started fails
            raise OSError("injected fsync failure")
        return fsync(fd)

    monkeypatch.setattr(offline_module.os, "fsync", fail_journal_fsync)
    adapter = FakeAdapter()
    result = asyncio.run(
        OfflineMaintenance(
            adapter,
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert adapter.calls == []


def test_durable_intent_failure_prevents_the_named_adapter_action(tmp_path, monkeypatch):
    fsync = offline_module.os.fsync
    count = 0

    def fail_before_preflight(fileno):
        nonlocal count
        count += 1
        # lock, run_started, precondition intent/completion, then preflight intent
        if count == 5:
            raise OSError("intent did not become durable")
        return fsync(fileno)

    monkeypatch.setattr(offline_module.os, "fsync", fail_before_preflight)
    adapter = FakeAdapter()
    result = asyncio.run(
        OfflineMaintenance(
            adapter,
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert adapter.calls == ["validate_preconditions"]


def test_lock_acquire_write_failure_removes_only_its_partial_lock(
    tmp_path, monkeypatch
):
    lock_path = tmp_path / "operator.lock"
    monkeypatch.setattr(
        offline_module.os, "write", lambda *_: (_ for _ in ()).throw(OSError("disk"))
    )
    with pytest.raises(OSError, match="disk"):
        FileOperatorLock(lock_path).acquire()
    assert lock_path.exists()
    monkeypatch.undo()
    with pytest.raises(ProtocolError, match="incomplete"):
        FileOperatorLock(lock_path).acquire()


@pytest.mark.parametrize("failure", ["write", "fsync"])
def test_recovery_marker_persistence_failure_never_reauthorizes_lock(
    tmp_path, monkeypatch, failure
):
    lock_path = tmp_path / "operator.lock"
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    if failure == "write":
        monkeypatch.setattr(
            offline_module.os,
            "write",
            lambda *_: (_ for _ in ()).throw(OSError("marker write failed")),
        )
    else:
        monkeypatch.setattr(
            offline_module.os,
            "fsync",
            lambda *_: (_ for _ in ()).throw(OSError("marker fsync failed")),
        )

    with pytest.raises(OSError, match="marker"):
        lock.retain_for_recovery()
    assert lock._fd is None
    monkeypatch.undo()
    with pytest.raises(ProtocolError, match="recovery"):
        FileOperatorLock(lock_path).acquire()


@pytest.mark.parametrize("content", [b"", b'{"state":"active"}', b"{broken\n"])
def test_empty_or_incomplete_persistent_lock_state_is_not_acquirable(
    tmp_path, content
):
    lock_path = tmp_path / "operator.lock"
    lock_path.write_bytes(content)
    with pytest.raises(ProtocolError, match="incomplete"):
        FileOperatorLock(lock_path).acquire()


def test_unexpected_operator_termination_leaves_lock_recovery_required(tmp_path):
    lock_path = tmp_path / "operator.lock"
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    lock._close_fd()
    with pytest.raises(ProtocolError, match="recovery"):
        FileOperatorLock(lock_path).acquire()


@pytest.mark.parametrize("failure", ["write", "fsync"])
def test_release_persistence_failure_closes_descriptor_and_stays_fail_closed(
    tmp_path, monkeypatch, failure
):
    lock_path = tmp_path / "operator.lock"
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    if failure == "write":
        monkeypatch.setattr(
            offline_module.os,
            "write",
            lambda *_: (_ for _ in ()).throw(OSError("released write failed")),
        )
    else:
        monkeypatch.setattr(
            offline_module.os,
            "fsync",
            lambda *_: (_ for _ in ()).throw(OSError("released fsync failed")),
        )

    with pytest.raises(OSError, match="released"):
        lock.release()
    assert lock._fd is None
    monkeypatch.undo()
    with pytest.raises(ProtocolError, match="incomplete|recovery"):
        FileOperatorLock(lock_path).acquire()


def test_lock_history_above_read_limit_is_rejected_not_prefix_accepted(
    tmp_path, monkeypatch
):
    lock_path = tmp_path / "operator.lock"
    monkeypatch.setattr(FileOperatorLock, "_MAX_HISTORY_BYTES", 80)
    lock_path.write_text(
        json.dumps(
            {
                "state": "active",
                "owner_token": "owner",
                "pid": 1,
                "timestamp": "2026-01-01T00:00:00+00:00",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ProtocolError, match="incomplete"):
        FileOperatorLock(lock_path).acquire()


@pytest.mark.parametrize(
    "records",
    [
        [{"state": "released", "owner_token": None, "pid": 1,
          "timestamp": "2026-01-01T00:00:00+00:00"}],
        [{"state": "active", "owner_token": "owner", "pid": 1}],
        [
            {"state": "active", "owner_token": "owner", "pid": 1,
             "timestamp": "2026-01-01T00:00:00+00:00"},
            {"state": "recovery_required", "owner_token": None, "pid": 1,
             "timestamp": "2026-01-01T00:00:01+00:00"},
            {"state": "active", "owner_token": "another", "pid": 1,
             "timestamp": "2026-01-01T00:00:02+00:00"},
        ],
    ],
)
def test_invalid_first_record_schema_or_transition_is_rejected(tmp_path, records):
    lock_path = tmp_path / "operator.lock"
    lock_path.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )
    with pytest.raises(ProtocolError, match="incomplete"):
        FileOperatorLock(lock_path).acquire()


def test_lock_release_does_not_delete_replacement_owned_by_another_process(tmp_path):
    lock_path = tmp_path / "operator.lock"
    lock = FileOperatorLock(lock_path)
    lock.acquire()
    os_fd = lock._fd
    offline_module.os.ftruncate(os_fd, 0)
    offline_module.os.lseek(os_fd, 0, offline_module.os.SEEK_SET)
    offline_module.os.write(os_fd, b"other owner")
    with pytest.raises(ProtocolError, match="owner"):
        lock.release()
    assert lock_path.read_text(encoding="utf-8") == "other owner"
    assert lock._fd is None


def test_lock_loss_after_preflight_blocks_next_adapter_action(tmp_path, monkeypatch):
    owned_locks = []
    original_acquire = FileOperatorLock.acquire

    def capture_lock(lock):
        original_acquire(lock)
        owned_locks.append(lock)

    monkeypatch.setattr(FileOperatorLock, "acquire", capture_lock)

    class LockChangingAdapter(FakeAdapter):
        async def validate_preconditions(self, *, phase):
            result = await super().validate_preconditions(phase=phase)
            if phase is Phase.PREFLIGHT:
                fd = owned_locks[0]._fd
                offline_module.os.ftruncate(fd, 0)
                offline_module.os.lseek(fd, 0, offline_module.os.SEEK_SET)
                offline_module.os.write(fd, b"replacement owner")
            return result

    adapter = LockChangingAdapter()
    result = asyncio.run(
        OfflineMaintenance(
            adapter,
            journal_path=tmp_path / "journal.jsonl",
            lock_path=tmp_path / "operator.lock",
        ).run()
    )
    assert result.phase is Phase.ABORTED
    assert result.safe_to_mutate is False
    assert adapter.calls == ["validate_preconditions"]
    assert (tmp_path / "operator.lock").read_text(encoding="utf-8") == (
        "replacement owner"
    )
    assert owned_locks[0]._fd is None


def test_maintenance_environment_timeouts_reach_offline_controller(tmp_path, monkeypatch):
    monkeypatch.setenv("MAINTENANCE_OFFLINE_OPERATION_TIMEOUT_SECONDS", "0.01")
    monkeypatch.setenv("MAINTENANCE_OFFLINE_TOTAL_TIMEOUT_SECONDS", "0.02")
    runner = OfflineMaintenance(
        FakeAdapter(),
        journal_path=tmp_path / "journal.jsonl",
        lock_path=tmp_path / "operator.lock",
    )
    assert runner.settings.operation_timeout_seconds == 0.01
    assert runner.settings.total_timeout_seconds == 0.02
