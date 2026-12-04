"""MongoDB ownership, readiness, reconnection, and shutdown for maintenance."""

import asyncio
import logging
from typing import Callable

logger = logging.getLogger(__name__)


class MaintenanceLifecycle:
    """Own one MongoDB manager and reuse its existing retry/supervision loops."""

    def __init__(
        self,
        *,
        manager_factory: Callable[[], object] | None = None,
        retry_connect_fn: Callable | None = None,
        upload_scanner_factory: Callable | None = None,
        cleanup_scanner_factory: Callable | None = None,
    ):
        self._manager_factory = manager_factory
        self._retry_connect_fn = retry_connect_fn
        self._upload_scanner_factory = upload_scanner_factory
        self._cleanup_scanner_factory = cleanup_scanner_factory
        self._started = False
        self._ready = False
        self._manager = None

    @property
    def ready(self) -> bool:
        """Internal readiness; true only while a verified Mongo handle is live."""
        manager = self._manager
        if not self._ready or manager is None:
            return False
        supervision_task = getattr(manager, "_supervision_task", None)
        return bool(
            manager.connected
            and manager.indexes_ready
            and supervision_task is not None
            and not supervision_task.done()
        )

    async def run(self, config, stop_event: asyncio.Event) -> None:
        """Connect, supervise/reconnect until stopped, and always close owned state."""
        if self._started:
            raise RuntimeError("MaintenanceLifecycle instances can only run once")
        self._started = True
        if not config.enabled or stop_event.is_set():
            return

        manager_factory = self._manager_factory
        retry_connect_fn = self._retry_connect_fn
        if manager_factory is None:
            from src.database.mongodb import MongoDB

            manager_factory = MongoDB
        if retry_connect_fn is None:
            from src.database.mongodb import retry_connect

            retry_connect_fn = retry_connect

        manager = manager_factory()
        self._manager = manager
        primary_error: BaseException | None = None
        try:
            while not stop_event.is_set():
                self._ready = False
                await retry_connect_fn(manager=manager, stop_event=stop_event)
                if stop_event.is_set():
                    break
                if not manager.connected or not manager.indexes_ready:
                    raise RuntimeError(
                        "MongoDB retry returned before readiness was established"
                    )

                await manager.start_supervision()
                supervision_task = manager._supervision_task
                if supervision_task is None:
                    raise RuntimeError("MongoDB supervision task was not started")
                self._ready = True

                scanner = self._create_upload_scanner(manager, config)
                cleanup_scanner = self._create_cleanup_scanner(manager, config)
                scanner_task = asyncio.create_task(
                    self._scan_tasks(
                        scanner,
                        cleanup_scanner,
                        config,
                        stop_event,
                    )
                )
                stop_waiter = asyncio.create_task(stop_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {supervision_task, stop_waiter, scanner_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if stop_waiter in done or stop_event.is_set():
                        break
                    if scanner_task in done:
                        scanner_task.result()
                        raise RuntimeError("Maintenance upload scan loop stopped")
                    # Consume supervisor outcome before handing reconnect to the
                    # existing retry_connect/backoff implementation.
                    supervision_task.result()
                finally:
                    if not scanner_task.done():
                        scanner_task.cancel()
                    await asyncio.gather(scanner_task, return_exceptions=True)
                    if not stop_waiter.done():
                        stop_waiter.cancel()
                    await asyncio.gather(stop_waiter, return_exceptions=True)

                self._ready = False
                await manager.stop_supervision()
                supervision_error = getattr(manager, "_supervision_error", None)
                if supervision_error is not None:
                    from src.database.mongodb import is_recoverable_mongo_error

                    if not is_recoverable_mongo_error(supervision_error):
                        raise supervision_error
                    manager._supervision_error = None
                if stop_event.is_set():
                    break
                logger.warning("Maintenance MongoDB connection lost; reconnecting")
        except BaseException as error:
            primary_error = error
            raise
        finally:
            self._ready = False
            cleanup = asyncio.create_task(self._close_manager(manager))
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                # Finish owned-resource cleanup even when the caller is cancelled.
                try:
                    await asyncio.shield(cleanup)
                except BaseException as cleanup_error:
                    logger.warning(
                        "Maintenance cleanup failed: exception_type=%s",
                        type(cleanup_error).__name__,
                    )
                if primary_error is None:
                    raise
            except BaseException as cleanup_error:
                if primary_error is None:
                    raise
                logger.warning(
                    "Maintenance cleanup failed: exception_type=%s",
                    type(cleanup_error).__name__,
                )
            finally:
                self._manager = None

    def _create_upload_scanner(self, manager, config):
        factory = self._upload_scanner_factory
        if factory is None:
            from src.config.config import settings
            from src.repository.gridfs_repository import GridFSRepository
            from src.maintenance.upload_scanner import UploadCandidateScanner

            factory = lambda owned_manager, batch_size: UploadCandidateScanner(
                owned_manager.db[settings.mongo_collection],
                GridFSRepository(owned_manager.db),
                batch_size=batch_size,
            )
        return factory(manager, config.batch_size)

    def _create_cleanup_scanner(self, manager, config):
        factory = self._cleanup_scanner_factory
        if factory is None:
            # Test/dry lifecycle managers without a database retain their
            # existing upload-only behavior; the owned Mongo manager always has it.
            if not hasattr(manager, "db"):
                return None
            from src.config.config import settings
            from src.repository.gridfs_cleanup_repository import (
                GridFSCleanupRepository,
            )
            from src.repository.gridfs_repository import GridFSRepository
            from src.repository.processing_repository import ProcessingRepository
            from src.maintenance.original_cleanup_scanner import (
                OriginalCleanupScanner,
            )

            factory = lambda owned_manager, batch_size: OriginalCleanupScanner(
                owned_manager.db[settings.mongo_collection],
                ProcessingRepository(owned_manager.db),
                GridFSRepository(owned_manager.db),
                GridFSCleanupRepository(owned_manager.db),
                batch_size=batch_size,
            )
        return factory(manager, config.batch_size)

    @staticmethod
    async def _scan_tasks(scanner, cleanup_scanner, config, stop_event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(
                    scanner.scan_batch(),
                    timeout=config.operation_timeout_seconds,
                )
            except asyncio.TimeoutError:
                logger.warning("Maintenance upload scan timed out")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning(
                    "Maintenance upload scan failed: exception_type=%s",
                    type(error).__name__,
                )

            if cleanup_scanner is not None and not stop_event.is_set():
                try:
                    await asyncio.wait_for(
                        cleanup_scanner.scan_batch(),
                        timeout=config.operation_timeout_seconds,
                    )
                except asyncio.TimeoutError:
                    logger.warning("Maintenance original cleanup scan timed out")
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    logger.warning(
                        "Maintenance original cleanup scan failed: "
                        "exception_type=%s",
                        type(error).__name__,
                    )

            if stop_event.is_set():
                return
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=config.poll_interval_seconds,
                )
            except asyncio.TimeoutError:
                continue

    @staticmethod
    async def _close_manager(manager) -> None:
        first_error: BaseException | None = None
        try:
            await manager.stop_supervision()
        except BaseException as error:
            first_error = error
        try:
            await manager.close()
        except BaseException as error:
            if first_error is None:
                first_error = error
        if first_error is not None:
            raise first_error
