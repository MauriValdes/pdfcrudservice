from dataclasses import dataclass
import asyncio
import json

import pytest

from src.maintenance.offline_maintenance import OfflineSettings, ProtocolError
from src.maintenance.offline_runtime import (
    OfflineRuntimeConfig,
    build_offline_runtime,
)


@dataclass
class InfraEvidence:
    operation: str
    verified: bool
    simulated: bool
    details: dict


class InfrastructureAdapter:
    def __init__(self, *, include_identity=True):
        self.include_identity = include_identity
        self.calls = []

    async def _evidence(self, method, **kwargs):
        self.calls.append(method)
        details = {
            "validate_preconditions": {
                "preconditions_valid": True,
                "phase": kwargs.get("phase"),
            },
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
            "probe_offline_allowed": {
                "connection_allowed": True,
                "mongo_ip": "10.0.0.9",
                "mongo_endpoint": {
                    "host": "10.0.0.9",
                    "port": 27017,
                    "container_id": "a" * 64,
                    "project": "pdf",
                    "network": "offline",
                    "network_name": "pdf_offline",
                    "network_id": "network-id",
                    "volume": "pdf_mongo",
                    "volume_driver": "local",
                    "volume_scope": "local",
                } if self.include_identity else None,
                **(
                    {}
                    if self.include_identity else {}
                ),
            },
            "probe_writer_denied": {
                "connection_denied": True,
                "stopped_writer_endpoints_absent": True,
            },
            "inspect_connections": {"unexpected_connections": False},
            "validate_window": {
                "operation": kwargs.get("operation"),
                "window_valid": True,
                "resource_identities_valid": True,
                "topology_valid": True,
                "mongo_ip_current": True,
                "mongo_endpoint": {
                    "host": "10.0.0.9",
                    "port": 27017,
                    "container_id": "a" * 64,
                    "project": "pdf",
                    "network": "offline",
                    "network_name": "pdf_offline",
                    "network_id": "network-id",
                    "volume": "pdf_mongo",
                    "volume_driver": "local",
                    "volume_scope": "local",
                },
                "writers_absent": True,
                "restart_policies_disabled": True,
            },
        }[method]
        return InfraEvidence(method, True, False, details)

    async def validate_preconditions(self, **kwargs):
        return await self._evidence("validate_preconditions", **kwargs)

    async def preflight(self, **kwargs):
        return await self._evidence("preflight", **kwargs)

    async def quarantine_network(self, **kwargs):
        return await self._evidence("quarantine_network", **kwargs)

    async def control_restarts(self, **kwargs):
        return await self._evidence("control_restarts", **kwargs)

    async def drain_writers(self, **kwargs):
        return await self._evidence("drain_writers", **kwargs)

    async def recover_mongo(self, **kwargs):
        return await self._evidence("recover_mongo", **kwargs)

    async def wait_mongo_ready(self, **kwargs):
        return await self._evidence("wait_mongo_ready", **kwargs)

    async def probe_offline_allowed(self, **kwargs):
        return await self._evidence("probe_offline_allowed", **kwargs)

    async def probe_writer_denied(self, **kwargs):
        return await self._evidence("probe_writer_denied", **kwargs)

    async def inspect_connections(self, **kwargs):
        return await self._evidence("inspect_connections", **kwargs)

    async def validate_window(self, **kwargs):
        return await self._evidence("validate_window", **kwargs)


class FakeClient:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.closed = False
        self.database = FakeDatabase(self)

    def __getitem__(self, name):
        return self.database

    def close(self):
        self.closed = True


class FakeDatabase:
    name = "offline_db"

    def __init__(self, client):
        self.client = client
        self.collections = {}

    def __getitem__(self, name):
        return self.collections.setdefault(name, object())


def runtime_config(tmp_path, **overrides):
    values = {
        "database_name": "offline_db",
        "collection_name": "offline_documents",
        "lock_path": tmp_path / "offline.lock",
        "journal_path": tmp_path / "offline.jsonl",
        "mongo_identity": "mongo-offline",
        "mongo_username": "offline-user",
        "mongo_password": "offline-password",
        "auth_source": "admin",
        "batch_size": 20,
        "max_upload_bytes": 1024,
    }
    values.update(overrides)
    return OfflineRuntimeConfig(**values)


def test_explicitly_configured_async_runtime_composes_with_injected_adapter(tmp_path):
    created_clients = []
    observed = {}

    def client_factory(**kwargs):
        client = FakeClient(**kwargs)
        created_clients.append(client)
        return client

    async def execute(context):
        observed.update(context=context, client=created_clients[-1])
        return "completed"

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(0.5, 5),
        executor=execute,
        client_factory=client_factory,
    )
    infra = InfrastructureAdapter()

    async def invoke():
        return await runtime(infra)

    result = asyncio.run(invoke())
    context = observed["context"]
    client = observed["client"]

    assert result == "completed"
    assert client.kwargs["host"] == "10.0.0.9"
    assert client.kwargs["directConnection"] is True
    assert client.kwargs["username"] == "offline-user"
    assert client.kwargs["password"] == "offline-password"
    assert context.window.journal is context.reconciler.journal
    assert context.window is context.reconciler.window
    assert context.scanner is context.reconciler.scanner
    assert context.processing_repository.collection is context.db["offline_documents"]
    assert context.document_repository.collection._collection is context.db[
        "offline_documents"
    ]
    assert context.gridfs_repository.db is context.db
    assert context.gridfs_cleanup_repository.db is context.db
    assert client.closed is True
    assert infra.calls.count("probe_offline_allowed") >= 2
    lock_record = json.loads(runtime_config(tmp_path).lock_path.read_text().splitlines()[-1])
    assert lock_record["state"] == "released"


def test_runtime_fails_closed_when_probe_omits_public_endpoint(tmp_path):
    client_calls = []

    def client_factory(**kwargs):
        client_calls.append(kwargs)
        return FakeClient(**kwargs)

    async def execute(_context):
        pytest.fail("executor must not run without identity-bound endpoint evidence")

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(0.5, 5),
        executor=execute,
        client_factory=client_factory,
    )

    async def invoke():
        with pytest.raises(ProtocolError, match="endpoint"):
            await runtime(InfrastructureAdapter(include_identity=False))

    asyncio.run(invoke())
    assert client_calls == []
    lock_record = json.loads(runtime_config(tmp_path).lock_path.read_text().splitlines()[-1])
    assert lock_record["state"] == "recovery_required"
    assert "offline_window_revoked" in runtime_config(tmp_path).journal_path.read_text()


def test_invalid_runtime_config_is_rejected_before_infrastructure_calls(tmp_path):
    with pytest.raises(ValueError, match="collection_name"):
        runtime_config(tmp_path, collection_name="")


def test_executor_exception_closes_client_and_retains_lock_for_recovery(tmp_path):
    clients = []

    def client_factory(**kwargs):
        client = FakeClient(**kwargs)
        clients.append(client)
        return client

    async def execute(_context):
        raise RuntimeError("injected executor failure")

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(0.5, 5),
        executor=execute,
        client_factory=client_factory,
    )

    async def invoke():
        with pytest.raises(RuntimeError, match="injected executor failure"):
            await runtime(InfrastructureAdapter())

    asyncio.run(invoke())
    assert clients[0].closed is True
    lock_record = json.loads(runtime_config(tmp_path).lock_path.read_text().splitlines()[-1])
    assert lock_record["state"] == "recovery_required"


def test_executor_cancellation_closes_client_and_retains_lock_for_recovery(tmp_path):
    clients = []

    def client_factory(**kwargs):
        client = FakeClient(**kwargs)
        clients.append(client)
        return client

    async def execute(_context):
        raise asyncio.CancelledError

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(0.5, 5),
        executor=execute,
        client_factory=client_factory,
    )

    async def invoke():
        with pytest.raises(asyncio.CancelledError):
            await runtime(InfrastructureAdapter())

    asyncio.run(invoke())
    assert clients[0].closed is True
    lock_record = json.loads(runtime_config(tmp_path).lock_path.read_text().splitlines()[-1])
    assert lock_record["state"] == "recovery_required"


def test_executor_timeout_closes_client_and_retains_lock_for_recovery(tmp_path):
    clients = []

    def client_factory(**kwargs):
        client = FakeClient(**kwargs)
        clients.append(client)
        return client

    async def execute(_context):
        await asyncio.sleep(3)

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(1, 2),
        executor=execute,
        client_factory=client_factory,
    )

    async def invoke():
        with pytest.raises(TimeoutError, match="deadline"):
            await runtime(InfrastructureAdapter())

    asyncio.run(invoke())
    assert clients[0].closed is True
    lock_record = json.loads(runtime_config(tmp_path).lock_path.read_text().splitlines()[-1])
    assert lock_record["state"] == "recovery_required"


def test_executor_cannot_return_success_after_revoking_window(tmp_path):
    clients = []

    def client_factory(**kwargs):
        client = FakeClient(**kwargs)
        clients.append(client)
        return client

    async def execute(context):
        await context.window.revoke("test ambiguous operation")
        return "misleading success"

    runtime = build_offline_runtime(
        runtime_config(tmp_path),
        controller_settings=OfflineSettings(0.5, 5),
        executor=execute,
        client_factory=client_factory,
    )

    async def invoke():
        with pytest.raises(ProtocolError, match="revoked"):
            await runtime(InfrastructureAdapter())

    asyncio.run(invoke())
    assert clients[0].closed is True
