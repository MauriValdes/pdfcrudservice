"""Real-Mongo lifecycle checks against the isolated testing identity."""

import asyncio

import pytest

from src.database.mongodb import MongoDB, db_connection
from src.maintenance.maintenance_config import MaintenanceSettings
from src.maintenance.maintenance_lifecycle import MaintenanceLifecycle


@pytest.mark.integration
@pytest.mark.asyncio
async def test_maintenance_owns_and_closes_a_real_testing_manager():
    manager = MongoDB.for_testing()
    lifecycle = MaintenanceLifecycle(manager_factory=lambda: manager)
    stop_event = asyncio.Event()
    task = asyncio.create_task(
        lifecycle.run(
            MaintenanceSettings(enabled=True, poll_interval_seconds=0.01),
            stop_event,
        )
    )
    try:
        for _ in range(500):
            if lifecycle.ready:
                break
            if task.done():
                task.result()
            await asyncio.sleep(0.01)

        assert lifecycle.ready is True
        assert manager is not db_connection
        assert manager.connected is True
        assert manager.indexes_ready is True
        assert manager.client is not db_connection.client
        assert manager.db.name == "pdf_database_test"

        stop_event.set()
        await asyncio.wait_for(task, timeout=5)
        assert lifecycle.ready is False
        assert manager.connected is False
        assert manager.client is None
        assert manager.db is None
        assert manager._supervision_task is None
    finally:
        if not task.done():
            stop_event.set()
            await asyncio.wait_for(task, timeout=5)
