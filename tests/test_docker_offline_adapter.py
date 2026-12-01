import asyncio
from dataclasses import dataclass
from pathlib import Path

import pytest

from src.maintenance.docker_offline_adapter import DockerOfflineAdapter
from src.maintenance.offline_maintenance import (
    Evidence,
    OfflineMaintenance,
    OfflineSettings,
    Phase,
    ProtocolError,
)


@dataclass
class InfraEvidence:
    operation: str
    verified: bool
    simulated: bool
    details: dict


class Infrastructure:
    async def validate_preconditions(self, *, phase):
        assert phase == Phase.PREFLIGHT.value
        return InfraEvidence("validate_preconditions", True, False,
                            {"preconditions_valid": True, "phase": phase})

    async def preflight(self):
        return InfraEvidence("preflight", True, False, {"writer_inventory_complete": True})


def test_adapter_translates_infrastructure_evidence_without_shared_type():
    adapter = DockerOfflineAdapter(Infrastructure())
    result = asyncio.run(adapter.validate_preconditions(phase=Phase.PREFLIGHT))
    assert type(result) is Evidence
    assert result.details["phase"] == "preflight"


def test_adapter_rejects_mismatched_operation_evidence():
    class Invalid(Infrastructure):
        async def preflight(self):
            return InfraEvidence("quarantine_network", True, False, {})

    with pytest.raises(ProtocolError):
        asyncio.run(DockerOfflineAdapter(Invalid()).preflight())


class FullSequenceInfrastructure:
    def __init__(self):
        self.stage = "initial"
        self.calls = []
        self.window_valid = True

    async def validate_preconditions(self, *, phase):
        self.calls.append(("validate", phase, self.stage))
        allowed = {
            "preflight": {"initial"},
            "network_quarantined": {"initial", "quarantine"},
            "writers_drained": {"quarantine", "offline"},
            "mongo_recovered": {"offline"},
        }
        assert self.stage in allowed[phase]
        return InfraEvidence("validate_preconditions", True, False, {
            "preconditions_valid": True, "phase": phase,
        })

    async def _result(self, operation, details):
        self.calls.append((operation, self.stage))
        return InfraEvidence(operation, True, False, details)

    async def preflight(self):
        return await self._result("preflight", {"writer_inventory_complete": True})

    async def quarantine_network(self):
        self.stage = "quarantine"
        return await self._result("quarantine_network", {
            "all_writer_routes_blocked": True,
            "existing_sessions_blocked": True,
            "external_writers_enumerated": True,
        })

    async def control_restarts(self):
        return await self._result("control_restarts", {"writer_restarts_disabled": True})

    async def drain_writers(self):
        self.stage = "offline"
        return await self._result("drain_writers", {"writers_drained": True})

    async def recover_mongo(self):
        return await self._result("recover_mongo", {
            "journal_recovered": True, "same_volume": True, "writers_absent": True,
        })

    async def wait_mongo_ready(self):
        return await self._result("wait_mongo_ready", {"mongo_ready": True})

    async def probe_offline_allowed(self):
        return await self._result("probe_offline_allowed", {"connection_allowed": True})

    async def probe_writer_denied(self):
        return await self._result("probe_writer_denied", {
            "connection_denied": True, "stopped_writer_endpoints_absent": True,
        })

    async def inspect_connections(self):
        return await self._result("inspect_connections", {"unexpected_connections": False})

    async def validate_window(self, *, operation, candidate_id=None):
        self.calls.append(("validate_window", operation, candidate_id))
        return InfraEvidence("validate_window", self.window_valid, False, {
            "operation": operation,
            "candidate_id": candidate_id,
            "window_valid": self.window_valid,
            "resource_identities_valid": self.window_valid,
            "topology_valid": self.window_valid,
            "mongo_ip_current": self.window_valid,
            "writers_absent": self.window_valid,
            "restart_policies_disabled": self.window_valid,
        })


def test_controller_runs_complete_phase_sequence_through_docker_adapter(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )

    async def run_and_close():
        result = await controller.run()
        assert result.window is not None
        await result.window.assert_active()
        await result.window.close()
        with pytest.raises(ProtocolError, match="revoked"):
            await result.window.assert_active()
        return result

    result = asyncio.run(run_and_close())

    assert result.safe_to_mutate is False
    assert result.reason == "exclusive offline window active"
    assert [call[0] for call in infrastructure.calls if call[0] != "validate"] == [
        "preflight", "quarantine_network", "control_restarts", "drain_writers",
        "recover_mongo", "wait_mongo_ready", "probe_offline_allowed",
        "probe_writer_denied", "inspect_connections", "validate_window",
        "validate_window",
    ]
    assert ("validate", "writers_drained", "quarantine") in infrastructure.calls
    assert ("validate", "mongo_recovered", "offline") in infrastructure.calls


def test_window_revokes_on_topology_validation_failure(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )
    result = asyncio.run(controller.run())
    assert result.window is not None
    infrastructure.window_valid = False

    with pytest.raises(ProtocolError, match="revoked"):
        asyncio.run(result.window.assert_active())
    assert result.window._revoked is True


def test_window_expires_monotonically_and_revokes(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )
    result = asyncio.run(controller.run())
    assert result.window is not None
    result.window._expires_at = 0

    with pytest.raises(TimeoutError, match="lease expired"):
        asyncio.run(result.window.assert_active())
    assert result.window._revoked is True


def test_window_revokes_if_lock_is_closed_externally(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )
    result = asyncio.run(controller.run())
    assert result.window is not None
    result.window._lock.release()

    with pytest.raises(ProtocolError, match="revoked"):
        asyncio.run(result.window.assert_active())
    assert result.window._revoked is True


def test_window_revokes_if_journal_becomes_corrupt(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )
    result = asyncio.run(controller.run())
    assert result.window is not None
    with (tmp_path / "journal").open("ab") as journal:
        journal.write(b"corrupt\n")

    with pytest.raises(ProtocolError, match="revoked"):
        asyncio.run(result.window.assert_active())
    assert result.window._revoked is True


def test_window_revokes_after_ambiguous_reconciliation_journal_outcome(tmp_path):
    infrastructure = FullSequenceInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=5),
    )
    result = asyncio.run(controller.run())
    assert result.window is not None
    result.window._journal.append(
        "reconciler-run",
        Phase.RECONCILE,
        "candidate_operation_result",
        candidate_id="candidate-1",
        operation="delete_partial",
        outcome="ambiguous",
        reason="acknowledgement was lost",
    )

    with pytest.raises(ProtocolError, match="revoked"):
        asyncio.run(result.window.assert_active())
    assert result.window._revoked is True


def test_controller_total_timeout_cancels_work_through_docker_adapter(tmp_path):
    class SlowInfrastructure(FullSequenceInfrastructure):
        def __init__(self):
            super().__init__()
            self.cancelled = False

        async def preflight(self):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise

    infrastructure = SlowInfrastructure()
    controller = OfflineMaintenance(
        DockerOfflineAdapter(infrastructure),
        journal_path=tmp_path / "journal",
        lock_path=tmp_path / "lock",
        settings=OfflineSettings(operation_timeout_seconds=1, total_timeout_seconds=0.5),
    )

    result = asyncio.run(controller.run())

    assert result.safe_to_mutate is False
    assert infrastructure.cancelled
