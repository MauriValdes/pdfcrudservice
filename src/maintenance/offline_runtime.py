"""Internal composition for the externally-invoked offline runtime.

The infrastructure package is deliberately not imported here. The caller
passes its adapter to the async callable returned by ``build_offline_runtime``.
"""

from __future__ import annotations

import asyncio
import inspect
import ipaddress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

from motor.motor_asyncio import AsyncIOMotorClient

from src.maintenance.docker_offline_adapter import DockerOfflineAdapter
from src.maintenance.offline_maintenance import (
    Evidence,
    OfflineMaintenance,
    OfflineSettings,
    OfflineWindow,
    Phase,
    ProtocolError,
)
from src.maintenance.offline_reconciliation import (
    OfflineInventoryScanner,
    OfflineReconciler,
)
from src.repository.document_repository import DocumentRepository
from src.repository.gridfs_cleanup_repository import GridFSCleanupRepository
from src.repository.gridfs_repository import GridFSRepository
from src.repository.processing_repository import ProcessingRepository


@dataclass(frozen=True)
class OfflineRuntimeConfig:
    """Explicit non-global settings required by one offline runtime."""

    database_name: str
    collection_name: str
    lock_path: str | Path
    journal_path: str | Path
    mongo_identity: str
    mongo_username: str
    mongo_password: str
    auth_source: str
    batch_size: int
    max_upload_bytes: int | None
    mongo_port: int = 27017

    def __post_init__(self):
        for name in (
            "database_name",
            "collection_name",
            "mongo_identity",
            "mongo_username",
            "mongo_password",
            "auth_source",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty explicit value")
        for name in ("lock_path", "journal_path"):
            value = getattr(self, name)
            if not isinstance(value, (str, Path)) or not str(value).strip():
                raise ValueError(f"{name} must be an explicit filesystem path")
        if isinstance(self.batch_size, bool) or not isinstance(self.batch_size, int) or self.batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        if self.max_upload_bytes is not None and (
            isinstance(self.max_upload_bytes, bool)
            or not isinstance(self.max_upload_bytes, int)
            or self.max_upload_bytes <= 0
        ):
            raise ValueError("max_upload_bytes must be a positive integer or None")
        if (
            isinstance(self.mongo_port, bool)
            or not isinstance(self.mongo_port, int)
            or not 1 <= self.mongo_port <= 65535
        ):
            raise ValueError("mongo_port must be a valid TCP port")
        if Path(self.lock_path).resolve() == Path(self.journal_path).resolve():
            raise ValueError("lock_path and journal_path must be distinct")


@dataclass(frozen=True)
class OfflineRuntimeContext:
    """Dependencies scoped to the active window; do not retain after executor."""

    db: Any
    window: OfflineWindow
    scanner: OfflineInventoryScanner
    reconciler: OfflineReconciler
    document_repository: DocumentRepository
    processing_repository: ProcessingRepository
    gridfs_repository: GridFSRepository
    gridfs_cleanup_repository: GridFSCleanupRepository


def _require_endpoint_evidence(
    evidence: Evidence, *, config: OfflineRuntimeConfig
) -> str:
    """Validate the public infrastructure endpoint contract before connecting."""
    if (
        not isinstance(evidence, Evidence)
        or evidence.operation != "probe_offline_allowed"
        or evidence.verified is not True
        or evidence.simulated is not False
        or evidence.details.get("connection_allowed") is not True
    ):
        raise ProtocolError(
            "offline Mongo endpoint evidence is absent, simulated, or unverified"
        )
    endpoint = evidence.details.get("mongo_endpoint")
    required = {
        "host", "port", "container_id", "project", "network", "network_name",
        "network_id", "volume", "volume_driver", "volume_scope",
    }
    if not isinstance(endpoint, dict) or set(endpoint) != required:
        raise ProtocolError("offline Mongo endpoint evidence is incomplete")
    address = endpoint.get("host")
    try:
        parsed_address = ipaddress.ip_address(address)
    except (ValueError, TypeError) as error:
        raise ProtocolError("offline Mongo endpoint must be an IP literal") from error
    if (
        isinstance(endpoint.get("port"), bool)
        or endpoint.get("port") != config.mongo_port
        or config.mongo_port != 27017
        or evidence.details.get("mongo_ip") != str(parsed_address)
        or any(
            not isinstance(endpoint.get(name), str) or not endpoint[name].strip()
            for name in required - {"host", "port"}
        )
        or len(endpoint["container_id"]) != 64
        or any(character not in "0123456789abcdef" for character in endpoint["container_id"].lower())
        or endpoint["network_name"] != f"{endpoint['project']}_{endpoint['network']}"
        or not endpoint["volume"].startswith(endpoint["project"] + "_")
    ):
        raise ProtocolError("offline Mongo endpoint does not match its public contract")
    return address


def build_offline_runtime(
    config: OfflineRuntimeConfig,
    *,
    controller_settings: OfflineSettings,
    executor: Callable[[OfflineRuntimeContext], Awaitable[Any]],
    client_factory: Callable[..., Any] = AsyncIOMotorClient,
) -> Callable[[Any], Awaitable[Any]]:
    """Return the ``async runtime(adapter)`` callable expected by infrastructure.

    ``executor`` is the internal lifecycle hook for later inventory/approval
    work. It receives dependencies only after a real window and identity-bound
    endpoint evidence have passed their gates.
    """
    if not isinstance(config, OfflineRuntimeConfig):
        raise TypeError("config must be OfflineRuntimeConfig")
    if not isinstance(controller_settings, OfflineSettings):
        raise TypeError("controller_settings must be OfflineSettings")
    if not callable(executor) or not callable(client_factory):
        raise TypeError("executor and client_factory must be callable")

    async def runtime(infrastructure_adapter):
        adapter = DockerOfflineAdapter(infrastructure_adapter)
        maintenance = OfflineMaintenance(
            adapter,
            journal_path=config.journal_path,
            lock_path=config.lock_path,
            settings=controller_settings,
        )
        result = await maintenance.run()
        window = result.window
        if (
            window is None
            or result.phase is not Phase.RECONCILE
            or result.safe_to_mutate is not False
        ):
            raise ProtocolError(
                f"offline maintenance did not open an ephemeral window: {result.reason}"
            )

        client = None
        try:
            await window.assert_active()
            endpoint_evidence = await adapter.probe_offline_allowed()
            host = _require_endpoint_evidence(endpoint_evidence, config=config)
            window.bind_mongo_endpoint(endpoint_evidence)
            await window.assert_active()

            client = client_factory(
                host=host,
                port=config.mongo_port,
                directConnection=True,
                username=config.mongo_username,
                password=config.mongo_password,
                authSource=config.auth_source,
                serverSelectionTimeoutMS=max(
                    1, int(controller_settings.operation_timeout_seconds * 1000)
                ),
            )
            db = client[config.database_name]
            documents = db[config.collection_name]
            document_repository = DocumentRepository(
                db, collection_name=config.collection_name
            )
            processing_repository = ProcessingRepository(
                db, collection_name=config.collection_name
            )
            gridfs_repository = GridFSRepository(db)
            gridfs_cleanup_repository = GridFSCleanupRepository(
                db, gridfs_repository=gridfs_repository
            )
            scanner = OfflineInventoryScanner(
                documents,
                gridfs_repository,
                processing_repository,
                gridfs_cleanup_repository,
                batch_size=config.batch_size,
                max_upload_bytes=config.max_upload_bytes,
            )
            reconciler = OfflineReconciler(
                scanner,
                documents=documents,
                document_repository=document_repository,
                gridfs_repository=gridfs_repository,
                gridfs_cleanup_repository=gridfs_cleanup_repository,
                processing_repository=processing_repository,
                window=window,
                journal=window.journal,
            )
            context = OfflineRuntimeContext(
                db=db,
                window=window,
                scanner=scanner,
                reconciler=reconciler,
                document_repository=document_repository,
                processing_repository=processing_repository,
                gridfs_repository=gridfs_repository,
                gridfs_cleanup_repository=gridfs_cleanup_repository,
            )
            await window.assert_active()
            value = executor(context)
            if not inspect.isawaitable(value):
                raise TypeError("offline runtime executor must return an awaitable")
            task = asyncio.ensure_future(value)
            remaining = window.remaining_seconds
            if remaining <= 0:
                task.cancel()
                task.add_done_callback(_consume_task_result)
                raise TimeoutError("offline window expired before runtime execution")
            try:
                done, _ = await asyncio.wait({task}, timeout=remaining)
            except asyncio.CancelledError:
                task.cancel()
                task.add_done_callback(_consume_task_result)
                raise
            if task not in done:
                task.cancel()
                task.add_done_callback(_consume_task_result)
                raise TimeoutError("offline runtime executor exceeded window deadline")
            value = task.result()
            await window.assert_active()
            client.close()
            client = None
            await window.close()
            if isinstance(value, (OfflineWindow, OfflineRuntimeContext)):
                raise ProtocolError("offline runtime cannot return an open window")
            return value
        except BaseException as error:
            cleanup_error = None
            if client is not None:
                try:
                    client.close()
                except BaseException as close_error:
                    cleanup_error = close_error
            try:
                await window.revoke(
                    f"offline runtime failed: {type(error).__name__}"
                )
            except BaseException as revoke_error:
                if cleanup_error is None:
                    cleanup_error = revoke_error
            if cleanup_error is not None:
                raise cleanup_error from error
            raise

    return runtime


def build_offline_reconciliation_runtime(
    config: OfflineRuntimeConfig,
    *,
    controller_settings: OfflineSettings,
    present: Callable[..., Awaitable[None]],
    approve: Callable[..., Awaitable[bool]],
    max_inventory_items: int,
    association_lease_seconds: int,
    client_factory: Callable[..., Any] = AsyncIOMotorClient,
) -> Callable[[Any], Awaitable[Any]]:
    """Compose the A2.2 workflow into the adapter callback required by B."""
    from src.maintenance.offline_workflow import (
        build_offline_reconciliation_executor,
    )

    executor = build_offline_reconciliation_executor(
        present=present,
        approve=approve,
        max_inventory_items=max_inventory_items,
        association_lease_seconds=association_lease_seconds,
    )
    return build_offline_runtime(
        config,
        controller_settings=controller_settings,
        executor=executor,
        client_factory=client_factory,
    )


def _consume_task_result(task: asyncio.Task) -> None:
    if task.cancelled():
        return
    try:
        task.exception()
    except BaseException:
        pass
