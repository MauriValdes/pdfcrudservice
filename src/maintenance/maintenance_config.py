"""Environment-backed settings for the standalone maintenance process."""

from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


PositiveInt = Annotated[int, Field(gt=0)]
PositiveFiniteFloat = Annotated[float, Field(gt=0, allow_inf_nan=False)]


class MaintenanceSettings(BaseSettings):
    """Validated configuration; values are conservative and operator-tunable."""

    enabled: bool = False
    batch_size: PositiveInt = 100
    poll_interval_seconds: PositiveFiniteFloat = 60.0
    operation_timeout_seconds: PositiveFiniteFloat = 30.0
    offline_operation_timeout_seconds: PositiveFiniteFloat = 30.0
    offline_total_timeout_seconds: PositiveFiniteFloat = 900.0

    model_config = SettingsConfigDict(env_prefix="MAINTENANCE_", extra="ignore")

    @field_validator(
        "batch_size",
        "poll_interval_seconds",
        "operation_timeout_seconds",
        "offline_operation_timeout_seconds",
        "offline_total_timeout_seconds",
        mode="before",
    )
    @classmethod
    def reject_boolean_numbers(cls, value):
        if isinstance(value, bool):
            raise ValueError("boolean values are not valid numeric settings")
        return value
