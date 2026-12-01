"""Standalone maintenance command; deliberately performs no maintenance yet."""

import logging

from src.maintenance.maintenance_config import MaintenanceSettings

logger = logging.getLogger(__name__)


def run_maintenance(config: MaintenanceSettings | None = None) -> None:
    """Validate configuration and exit without acquiring resources or spawning work."""
    config = config or MaintenanceSettings()
    if not config.enabled:
        logger.info("Maintenance disabled; exiting without side effects")
        return
    logger.info(
        "Maintenance enabled but no maintenance tasks are implemented; exiting"
    )


def main() -> None:
    """Docker-compatible process entrypoint, independent of the HTTP application."""
    from src.core.logging_config import configure_logging

    configure_logging("pdf-maintenance")
    run_maintenance(MaintenanceSettings())


if __name__ == "__main__":
    main()
