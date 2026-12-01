"""Explicit boundary from the maintenance controller to the infrastructure adapter.

The infrastructure package owns Docker operations and its evidence type. This
module translates that public envelope without importing infrastructure (or
sharing its dependency graph with the service).
"""
from __future__ import annotations

from src.maintenance.offline_maintenance import Evidence, Phase, ProtocolError


class DockerOfflineAdapter:
    """Adapt ``MongoNetworkIsolationAdapter`` to the controller contract."""

    def __init__(self, infrastructure_adapter):
        self._adapter = infrastructure_adapter

    async def _call(self, method: str, **kwargs) -> Evidence:
        result = await getattr(self._adapter, method)(**kwargs)
        operation = getattr(result, "operation", None)
        verified = getattr(result, "verified", None)
        simulated = getattr(result, "simulated", None)
        details = getattr(result, "details", None)
        if (
            operation != method
            or type(verified) is not bool
            or type(simulated) is not bool
            or not isinstance(details, dict)
        ):
            raise ProtocolError(f"infrastructure returned invalid {method} evidence")
        return Evidence(operation, verified, simulated, details)

    async def validate_preconditions(self, *, phase: Phase) -> Evidence:
        return await self._call("validate_preconditions", phase=phase.value)

    async def preflight(self) -> Evidence:
        return await self._call("preflight")

    async def quarantine_network(self) -> Evidence:
        return await self._call("quarantine_network")

    async def control_restarts(self) -> Evidence:
        return await self._call("control_restarts")

    async def drain_writers(self) -> Evidence:
        return await self._call("drain_writers")

    async def recover_mongo(self) -> Evidence:
        return await self._call("recover_mongo")

    async def wait_mongo_ready(self) -> Evidence:
        return await self._call("wait_mongo_ready")

    async def probe_offline_allowed(self) -> Evidence:
        return await self._call("probe_offline_allowed")

    async def probe_writer_denied(self) -> Evidence:
        return await self._call("probe_writer_denied")

    async def inspect_connections(self) -> Evidence:
        return await self._call("inspect_connections")

    async def validate_window(
        self, *, operation: str, candidate_id: str | None = None
    ) -> Evidence:
        if candidate_id is None:
            return await self._call("validate_window", operation=operation)
        return await self._call(
            "validate_window", operation=operation, candidate_id=candidate_id
        )
