"""Standalone maintenance command with no HTTP or worker dependencies."""

import asyncio
import logging
import signal
from typing import Callable

from src.maintenance.maintenance_config import MaintenanceSettings

logger = logging.getLogger(__name__)


def install_signal_handlers(
    loop,
    stop_event: asyncio.Event,
    *,
    signal_module=signal,
) -> Callable[[], None]:
    """Turn SIGTERM/Ctrl+C into one orderly stop request."""
    installed: list[tuple[int, object]] = []
    restored = False

    def restore_handlers() -> None:
        nonlocal restored
        if restored:
            return
        restored = True
        first_error: BaseException | None = None
        for signum, previous in reversed(installed):
            try:
                signal_module.signal(signum, previous)
            except BaseException as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error

    def request_stop(_signum, _frame) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    try:
        for name in ("SIGINT", "SIGTERM"):
            signum = getattr(signal_module, name, None)
            if signum is not None:
                installed.append(
                    (signum, signal_module.signal(signum, request_stop))
                )
    except BaseException:
        try:
            restore_handlers()
        except BaseException:
            pass
        raise
    return restore_handlers


async def run_maintenance(
    config: MaintenanceSettings | None = None,
    *,
    lifecycle_factory=None,
    signal_module=signal,
) -> None:
    """Run an owned lifecycle only when enabled; disabled startup stays inert."""
    config = config or MaintenanceSettings()
    if not config.enabled:
        logger.info("Maintenance disabled; exiting without side effects")
        return

    if lifecycle_factory is None:
        from src.maintenance.maintenance_lifecycle import MaintenanceLifecycle

        lifecycle_factory = MaintenanceLifecycle
    lifecycle = lifecycle_factory()
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    restore_handlers = install_signal_handlers(
        loop,
        stop_event,
        signal_module=signal_module,
    )
    try:
        await lifecycle.run(config, stop_event)
    except BaseException:
        try:
            restore_handlers()
        except BaseException:
            pass
        raise
    else:
        restore_handlers()


def main() -> None:
    """Docker-compatible process entrypoint, independent of the HTTP application."""
    from src.core.logging_config import configure_logging

    configure_logging("pdf-maintenance")
    asyncio.run(run_maintenance(MaintenanceSettings()))


if __name__ == "__main__":
    main()
