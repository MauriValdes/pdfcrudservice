"""Lifecycle guarantees for the standalone maintenance process."""

import asyncio
from unittest.mock import Mock

import pytest

from src.maintenance.maintenance_config import MaintenanceSettings
from src.maintenance.maintenance_lifecycle import MaintenanceLifecycle


class FakeMongoManager:
    def __init__(self):
        self.connected = False
        self.indexes_ready = False
        self._supervision_error = None
        self.supervision_task = None
        self._supervision_task = None
        self.supervision_stop = None
        self.supervision_started = 0
        self.supervision_stopped = 0
        self.closed = 0

    async def start_supervision(self):
        self.supervision_started += 1
        self.supervision_stop = asyncio.Event()

        async def supervise():
            await self.supervision_stop.wait()

        self.supervision_task = asyncio.create_task(supervise())
        self._supervision_task = self.supervision_task

    async def stop_supervision(self):
        self.supervision_stopped += 1
        task, self.supervision_task = self.supervision_task, None
        self._supervision_task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def close(self):
        self.closed += 1
        self.connected = False
        self.indexes_ready = False


class FakeUploadScanner:
    async def scan_batch(self):
        return []


def _scanner_factory(manager, batch_size):
    return FakeUploadScanner()


def _settings(enabled=True):
    return MaintenanceSettings(
        enabled=enabled,
        poll_interval_seconds=0.01,
        operation_timeout_seconds=0.1,
    )


def test_disabled_maintenance_does_not_construct_manager_or_start_tasks():
    manager_factory = Mock(side_effect=AssertionError("must remain inert"))
    lifecycle = MaintenanceLifecycle(manager_factory=manager_factory)
    stop = asyncio.Event()

    async def run_disabled():
        await lifecycle.run(_settings(enabled=False), stop)

    asyncio.run(run_disabled())
    manager_factory.assert_not_called()


@pytest.mark.asyncio
async def test_startup_owns_manager_and_publishes_internal_readiness():
    manager = FakeMongoManager()
    stop = asyncio.Event()
    connected = asyncio.Event()

    async def connect_with_retry(*, manager, stop_event):
        manager.connected = True
        manager.indexes_ready = True
        connected.set()

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=connect_with_retry,
        upload_scanner_factory=_scanner_factory,
    )
    running = asyncio.create_task(lifecycle.run(_settings(), stop))

    await asyncio.wait_for(connected.wait(), timeout=1)
    for _ in range(100):
        if lifecycle.ready:
            break
        await asyncio.sleep(0)
    assert lifecycle.ready is True
    assert manager.supervision_started == 1
    stop.set()
    await asyncio.wait_for(running, timeout=1)

    assert lifecycle.ready is False
    assert manager.supervision_stopped == 1
    assert manager.closed == 1


@pytest.mark.asyncio
async def test_supervisor_failure_reconnects_once_then_recovers():
    manager = FakeMongoManager()
    stop = asyncio.Event()
    attempts = 0
    recovered = asyncio.Event()

    async def connect_with_retry(*, manager, stop_event):
        nonlocal attempts
        attempts += 1
        manager.connected = True
        manager.indexes_ready = True
        if attempts == 2:
            recovered.set()

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=connect_with_retry,
        upload_scanner_factory=_scanner_factory,
    )
    running = asyncio.create_task(lifecycle.run(_settings(), stop))
    # Let startup finish before simulating the first established connection loss.
    for _ in range(100):
        if manager.supervision_started == 1:
            break
        await asyncio.sleep(0)
    manager.connected = False
    manager.indexes_ready = False
    manager.supervision_stop.set()

    await asyncio.wait_for(recovered.wait(), timeout=1)
    for _ in range(100):
        if manager.supervision_started == 2 and lifecycle.ready:
            break
        await asyncio.sleep(0)
    assert lifecycle.ready is True
    assert attempts == 2
    assert manager.supervision_started == 2

    stop.set()
    await asyncio.wait_for(running, timeout=1)
    assert manager.closed == 1
    assert manager.supervision_stopped == 2


@pytest.mark.asyncio
async def test_readiness_tracks_manager_indexes_supervisor_and_recovers():
    manager = FakeMongoManager()
    stop = asyncio.Event()
    attempts = 0
    recovered = asyncio.Event()

    async def connect_with_retry(*, manager, stop_event):
        nonlocal attempts
        attempts += 1
        manager.connected = True
        manager.indexes_ready = True
        if attempts == 2:
            recovered.set()

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=connect_with_retry,
        upload_scanner_factory=_scanner_factory,
    )
    running = asyncio.create_task(lifecycle.run(_settings(), stop))
    for _ in range(100):
        if lifecycle.ready:
            break
        await asyncio.sleep(0)

    assert lifecycle.ready is True

    # Reproduce the window where the lifecycle's cached bit has not yet been
    # cleared by the completed supervisor.
    manager.connected = False
    assert lifecycle.ready is False
    manager.connected = True
    manager.indexes_ready = False
    assert lifecycle.ready is False
    manager.indexes_ready = True

    live_supervisor = manager._supervision_task
    completed_supervisor = asyncio.create_task(asyncio.sleep(0))
    await completed_supervisor
    manager._supervision_task = completed_supervisor
    assert lifecycle.ready is False
    manager._supervision_task = live_supervisor
    assert lifecycle.ready is True

    manager.connected = False
    manager.indexes_ready = False
    manager.supervision_stop.set()
    await asyncio.wait_for(recovered.wait(), timeout=1)
    for _ in range(100):
        if lifecycle.ready:
            break
        await asyncio.sleep(0)
    assert lifecycle.ready is True

    stop.set()
    await asyncio.wait_for(running, timeout=1)
    assert lifecycle.ready is False
    assert manager.closed == 1


@pytest.mark.asyncio
async def test_shutdown_during_connect_and_external_cancellation_close_owned_manager():
    manager = FakeMongoManager()
    entered_connect = asyncio.Event()
    never = asyncio.Event()

    async def blocked_connect(*, manager, stop_event):
        entered_connect.set()
        await never.wait()

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=blocked_connect,
        upload_scanner_factory=_scanner_factory,
    )
    running = asyncio.create_task(lifecycle.run(_settings(), asyncio.Event()))
    await asyncio.wait_for(entered_connect.wait(), timeout=1)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(running, timeout=1)

    assert manager.closed == 1
    assert manager.supervision_started == 0
    assert lifecycle.ready is False


@pytest.mark.asyncio
async def test_stop_during_startup_connect_closes_manager_without_readiness():
    manager = FakeMongoManager()
    entered_connect = asyncio.Event()

    async def stop_aware_connect(*, manager, stop_event):
        entered_connect.set()
        await stop_event.wait()

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=stop_aware_connect,
        upload_scanner_factory=_scanner_factory,
    )
    stop = asyncio.Event()
    running = asyncio.create_task(lifecycle.run(_settings(), stop))
    await asyncio.wait_for(entered_connect.wait(), timeout=1)
    stop.set()
    await asyncio.wait_for(running, timeout=1)

    assert lifecycle.ready is False
    assert manager.supervision_started == 0
    assert manager.closed == 1


@pytest.mark.asyncio
async def test_lifecycle_instance_cannot_start_duplicate_local_loops():
    manager = FakeMongoManager()
    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        upload_scanner_factory=_scanner_factory,
    )
    stop = asyncio.Event()
    stop.set()

    await lifecycle.run(_settings(), stop)
    with pytest.raises(RuntimeError, match="only run once"):
        await lifecycle.run(_settings(), stop)

    assert manager.closed == 0


@pytest.mark.asyncio
async def test_shutdown_cancels_inflight_read_only_scan_and_closes_manager():
    manager = FakeMongoManager()
    scan_started = asyncio.Event()
    scan_cancelled = asyncio.Event()

    class BlockingScanner:
        async def scan_batch(self):
            scan_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                scan_cancelled.set()
                raise

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=lambda **kwargs: _connect(kwargs["manager"]),
        upload_scanner_factory=lambda owned_manager, batch_size: BlockingScanner(),
    )
    stop = asyncio.Event()
    running = asyncio.create_task(lifecycle.run(_settings(), stop))
    await asyncio.wait_for(scan_started.wait(), timeout=1)
    stop.set()
    await asyncio.wait_for(running, timeout=1)

    assert scan_cancelled.is_set()
    assert manager.closed == 1
    assert lifecycle.ready is False


@pytest.mark.asyncio
async def test_lifecycle_runs_completed_original_cleanup_scanner_and_shuts_down():
    manager = FakeMongoManager()
    cleanup_scan_started = asyncio.Event()
    cleanup_scan_cancelled = asyncio.Event()

    class BlockingCleanupScanner:
        async def scan_batch(self):
            cleanup_scan_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cleanup_scan_cancelled.set()
                raise

    lifecycle = MaintenanceLifecycle(
        manager_factory=lambda: manager,
        retry_connect_fn=lambda **kwargs: _connect(kwargs["manager"]),
        upload_scanner_factory=_scanner_factory,
        cleanup_scanner_factory=lambda owned_manager, batch_size: (
            BlockingCleanupScanner()
        ),
    )
    stop = asyncio.Event()
    running = asyncio.create_task(lifecycle.run(_settings(), stop))
    await asyncio.wait_for(cleanup_scan_started.wait(), timeout=1)

    stop.set()
    await asyncio.wait_for(running, timeout=1)

    assert cleanup_scan_cancelled.is_set()
    assert manager.closed == 1
    assert lifecycle.ready is False


async def _connect(manager):
    manager.connected = True
    manager.indexes_ready = True
