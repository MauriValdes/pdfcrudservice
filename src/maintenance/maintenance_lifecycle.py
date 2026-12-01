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
    ):
        self._manager_factory = manager_factory
        self._retry_connect_fn = retry_connect_fn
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

                stop_waiter = asyncio.create_task(stop_event.wait())
                try:
                    done, _ = await asyncio.wait(
                        {supervision_task, stop_waiter},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if stop_waiter in done or stop_event.is_set():
                        break
                    # Consume supervisor outcome before handing reconnect to the
                    # existing retry_connect/backoff implementation.
                    supervision_task.result()
                finally:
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
