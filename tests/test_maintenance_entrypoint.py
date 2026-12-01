"""Configuration and no-side-effect guarantees for maintenance."""

import importlib
import logging
import runpy
import sys
from unittest.mock import Mock

import pytest
from pydantic import ValidationError


ENVIRONMENT = (
    "MAINTENANCE_ENABLED",
    "MAINTENANCE_BATCH_SIZE",
    "MAINTENANCE_POLL_INTERVAL_SECONDS",
    "MAINTENANCE_OPERATION_TIMEOUT_SECONDS",
)


def _settings(monkeypatch):
    for name in ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    return importlib.import_module(
        "src.maintenance.maintenance_config"
    ).MaintenanceSettings


def test_defaults_disabled_and_entrypoint_is_inert(monkeypatch):
    settings = _settings(monkeypatch)()
    assert settings.enabled is False
    assert settings.batch_size > 0
    assert settings.poll_interval_seconds > 0
    assert settings.operation_timeout_seconds > 0

    importlib.import_module("src.maintenance.entrypoint").run_maintenance(settings)


def test_environment_settings_are_parsed(monkeypatch):
    Settings = _settings(monkeypatch)
    monkeypatch.setenv("MAINTENANCE_ENABLED", "true")
    monkeypatch.setenv("MAINTENANCE_BATCH_SIZE", "25")
    monkeypatch.setenv("MAINTENANCE_POLL_INTERVAL_SECONDS", "2.5")
    monkeypatch.setenv("MAINTENANCE_OPERATION_TIMEOUT_SECONDS", "8")

    config = Settings()
    assert config.enabled is True
    assert config.batch_size == 25
    assert config.poll_interval_seconds == 2.5
    assert config.operation_timeout_seconds == 8.0


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("MAINTENANCE_BATCH_SIZE", "0"),
        ("MAINTENANCE_BATCH_SIZE", "-1"),
        ("MAINTENANCE_BATCH_SIZE", "1.5"),
        ("MAINTENANCE_POLL_INTERVAL_SECONDS", "0"),
        ("MAINTENANCE_POLL_INTERVAL_SECONDS", "nan"),
        ("MAINTENANCE_POLL_INTERVAL_SECONDS", "inf"),
        ("MAINTENANCE_OPERATION_TIMEOUT_SECONDS", "-1"),
        ("MAINTENANCE_OPERATION_TIMEOUT_SECONDS", "nan"),
    ],
)
def test_rejects_invalid_sizes_intervals_and_timeouts(monkeypatch, name, value):
    Settings = _settings(monkeypatch)
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        Settings()


def test_module_entrypoint_uses_logging_and_never_imports_runtime_services(
    monkeypatch,
):
    sys.modules.pop("src.maintenance.entrypoint", None)
    settings_module = importlib.import_module(
        "src.maintenance.maintenance_config"
    )
    monkeypatch.setattr(settings_module, "MaintenanceSettings", lambda: type(
        "Settings", (), {
            "enabled": True,
            "batch_size": 10,
            "poll_interval_seconds": 1.0,
            "operation_timeout_seconds": 1.0,
        }
    )())
    logging_setup = Mock()
    monkeypatch.setitem(
        sys.modules,
        "src.core.logging_config",
        type("LoggingModule", (), {"configure_logging": logging_setup}),
    )
    for forbidden in (
        "src.main",
        "src.database.mongodb",
        "src.worker.worker_runner",
        "src.maintenance.lifecycle",
    ):
        monkeypatch.delitem(sys.modules, forbidden, raising=False)

    runpy.run_module("src.maintenance.entrypoint", run_name="__main__")

    logging_setup.assert_called_once_with("pdf-maintenance")
    assert not any(
        name in sys.modules
        for name in (
            "src.main",
            "src.database.mongodb",
            "src.worker.worker_runner",
            "src.maintenance.lifecycle",
        )
    )
