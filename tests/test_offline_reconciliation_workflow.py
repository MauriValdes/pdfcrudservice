import asyncio
from datetime import datetime, timezone
import inspect
from types import SimpleNamespace

import pytest

from src.maintenance.offline_maintenance import OfflineSettings, ProtocolError
from src.maintenance.offline_reconciliation import (
    ActionResult,
    AnomalyClass,
    InventoryItem,
    InventoryReport,
    OfflineAction,
)
from src.maintenance.offline_workflow import (
    build_offline_reconciliation_executor,
)
from src.maintenance.offline_runtime import (
    OfflineRuntimeConfig,
    build_offline_reconciliation_runtime,
)


class Journal:
    def __init__(self):
        self.events = []

    def append(self, run_id, phase, event, **fields):
        self.events.append((run_id, phase, event, fields))


class Window:
    run_id = "offline-run"

    def __init__(self):
        self.journal = Journal()
        self.active = True
        self.revoked = []
        self.assertions = 0

    async def assert_active(self):
        self.assertions += 1
        if not self.active:
            raise TimeoutError("test window inactive")

    async def revoke(self, reason):
        self.active = False
        self.revoked.append(reason)


class Scanner:
    def __init__(self, items):
        self.items = items
        self.scans = 0

    async def scan_all(self, *, max_items):
        self.scans += 1
        assert len(self.items) <= max_items
        return InventoryReport(
            report_id="report-1",
            generated_at=datetime.now(timezone.utc).isoformat(),
            scanned_documents=4,
            scanned_files=3,
            scanned_chunks=5,
            items=tuple(self.items),
        )


class Reconciler:
    def __init__(self, *, outcomes=None):
        self.executions = []
        self.outcomes = outcomes or {}

    async def execute(self, candidate, action, *, lease_until=None):
        self.executions.append((candidate, action, lease_until))
        outcome, reason = self.outcomes.get(
            candidate.candidate_id, ("completed", "test result")
        )
        return ActionResult(candidate.candidate_id, action, outcome, reason)


def _item(candidate_id, classification):
    return InventoryItem(
        candidate_id=candidate_id,
        identity_hash=f"hash-{candidate_id}",
        classification=classification,
        resource="test-resource",
        reason="test-reason",
    )


def _context(items, *, outcomes=None):
    window = Window()
    scanner = Scanner(items)
    reconciler = Reconciler(outcomes=outcomes)
    context = SimpleNamespace(
        window=window,
        scanner=scanner,
        reconciler=reconciler,
    )
    return context, scanner, reconciler, window


def test_workflow_presents_full_readonly_inventory_before_individual_approval():
    complete = _item("candidate-complete", AnomalyClass.COMPLETE_RECOVERABLE)
    ambiguous = _item("candidate-ambiguous", AnomalyClass.AMBIGUOUS_WRITE)
    context, scanner, reconciler, window = _context([complete, ambiguous])
    events = []
    presented = []
    approvals = []

    async def present(report):
        events.append("present")
        presented.append(report)

    async def approve(report_id, candidate, action):
        events.append("approve")
        approvals.append((report_id, candidate, action))
        return candidate["candidate_id"] == complete.candidate_id

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    result = asyncio.run(executor(context))

    assert scanner.scans == 1
    assert events[0] == "present"
    assert presented[0]["report_id"] == "report-1"
    public_items = {
        candidate["candidate_id"]: candidate
        for candidate in presented[0]["items"]
    }
    assert (
        public_items[complete.candidate_id]["permitted_action"]
        == OfflineAction.ASSOCIATE_COMPLETE.value
    )
    assert public_items[ambiguous.candidate_id]["permitted_action"] is None
    assert len(approvals) == 1
    assert approvals[0][0] == "report-1"
    assert approvals[0][1]["candidate_id"] == complete.candidate_id
    assert approvals[0][2] == OfflineAction.ASSOCIATE_COMPLETE.value
    assert [row[0] for row in reconciler.executions] == [complete]
    assert reconciler.executions[0][1] is OfflineAction.ASSOCIATE_COMPLETE
    assert reconciler.executions[0][2] > datetime.now(timezone.utc)
    assert result.inventory["items"][1]["candidate_id"] == ambiguous.candidate_id
    events_in_journal = [event for _, _, event, _ in window.journal.events]
    assert "offline_inventory_completed" in events_in_journal
    assert "candidate_approval_granted" in events_in_journal
    assert "candidate_preserved" in events_in_journal


def test_workflow_rejects_non_boolean_approval_without_executing():
    item = _item("candidate-1", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, window = _context([item])

    async def present(_report):
        return None

    async def approve(*_args):
        return "yes"

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    async def invoke():
        with pytest.raises(ValueError, match="strict boolean"):
            await executor(context)

    asyncio.run(invoke())
    assert reconciler.executions == []
    assert window.revoked


def test_declined_candidate_is_not_executed_and_decision_is_journaled():
    item = _item("candidate-declined", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, window = _context([item])

    async def present(_report):
        return None

    async def approve(_report_id, _candidate, _action):
        return False

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    result = asyncio.run(executor(context))

    assert reconciler.executions == []
    assert result.decisions[0]["outcome"] == "declined"
    assert any(
        event == "candidate_approval_declined"
        for _, _, event, _ in window.journal.events
    )


def test_workflow_stops_and_revokes_after_ambiguous_result():
    first = _item("candidate-1", AnomalyClass.IDENTIFIABLE_PARTIAL)
    second = _item("candidate-2", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, window = _context(
        [first, second],
        outcomes={first.candidate_id: ("ambiguous", "ack uncertain")},
    )
    approval_calls = []

    async def present(_report):
        return None

    async def approve(_report_id, _candidate, _action):
        approval_calls.append(True)
        return True

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    async def invoke():
        with pytest.raises(ProtocolError, match="ambiguous result"):
            await executor(context)

    asyncio.run(invoke())

    assert len(approval_calls) == 1
    assert len(reconciler.executions) == 1
    assert window.revoked


def test_expired_window_after_approval_does_not_execute_action():
    item = _item("candidate-1", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, window = _context([item])

    async def present(_report):
        return None

    async def approve(_report_id, _candidate, _action):
        window.active = False
        return True

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    async def invoke():
        with pytest.raises(TimeoutError, match="inactive"):
            await executor(context)

    asyncio.run(invoke())
    assert reconciler.executions == []
    assert window.revoked


def test_stale_candidate_result_is_reported_without_reusing_approval():
    item = _item("candidate-stale", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, _window = _context(
        [item],
        outcomes={item.candidate_id: ("stale", "candidate changed")},
    )
    approval_count = []

    async def present(_report):
        return None

    async def approve(_report_id, _candidate, _action):
        approval_count.append(True)
        return True

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    result = asyncio.run(executor(context))

    assert len(approval_count) == 1
    assert len(reconciler.executions) == 1
    assert result.actions[0]["outcome"] == "stale"


def test_cancelled_approval_revokes_window_without_mutation():
    item = _item("candidate-1", AnomalyClass.IDENTIFIABLE_PARTIAL)
    context, _, reconciler, window = _context([item])

    async def present(_report):
        return None

    async def approve(*_args):
        raise asyncio.CancelledError

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=10,
        association_lease_seconds=60,
    )

    async def invoke():
        with pytest.raises(asyncio.CancelledError):
            await executor(context)

    asyncio.run(invoke())
    assert reconciler.executions == []
    assert window.revoked


def test_composed_reconciliation_factory_returns_runtime_adapter_callable(tmp_path):
    async def present(_report):
        return None

    async def approve(_report_id, _candidate, _action):
        return False

    runtime = build_offline_reconciliation_runtime(
        OfflineRuntimeConfig(
            database_name="offline",
            collection_name="documents",
            lock_path=tmp_path / "lock",
            journal_path=tmp_path / "journal",
            mongo_identity="offline-mongo",
            mongo_username="offline-user",
            mongo_password="offline-secret",
            auth_source="admin",
            batch_size=10,
            max_upload_bytes=1024,
        ),
        controller_settings=OfflineSettings(0.5, 5),
        present=present,
        approve=approve,
        max_inventory_items=100,
        association_lease_seconds=60,
        client_factory=lambda **_kwargs: None,
    )

    assert callable(runtime)
    assert inspect.iscoroutinefunction(runtime)
