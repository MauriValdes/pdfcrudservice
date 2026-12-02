"""Internal restore → validation → explicit manual-resume approval composition."""
from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol
from urllib.parse import urlsplit

from src.maintenance.backup_restore import (
    IsolatedBackupRestore,
    RestoreError,
    RestoreTarget,
)
from src.maintenance.restore_validation import (
    RestoredMongoValidator,
    RestoreValidationError,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RestorePreflightEvidence:
    """Minimum B4 proof required before the restore mutator can run."""

    verified: bool
    simulated: bool
    observed_at: datetime
    details: dict


class RestorePreflightEvidenceProvider(Protocol):
    def inspect(self, target: RestoreTarget) -> RestorePreflightEvidence: ...


class VerifiedRestorePreflight:
    """Adapt B4's typed evidence into the legacy preflight interface."""

    _REQUIRED_TRUE = {
        "destination_empty": True,
        "isolated": True,
        "source_reachable": False,
        "api_active": False,
        "worker_active": False,
        "maintenance_active": False,
        "credential_valid": True,
        "restore_role_minimal": True,
    }

    def __init__(self, provider: RestorePreflightEvidenceProvider):
        if provider is None or not callable(getattr(provider, "inspect", None)):
            raise TypeError("a real restore preflight evidence provider is required")
        self.provider = provider

    def inspect(self, target: RestoreTarget) -> dict:
        evidence = self.provider.inspect(target)
        if (
            not isinstance(evidence, RestorePreflightEvidence)
            or evidence.verified is not True
            or evidence.simulated is not False
            or not isinstance(evidence.observed_at, datetime)
            or evidence.observed_at.tzinfo is None
            or evidence.observed_at > datetime.now(timezone.utc)
            or (datetime.now(timezone.utc) - evidence.observed_at).total_seconds() > 30
            or not isinstance(evidence.details, dict)
        ):
            raise RestoreError("destination preflight evidence is absent, simulated, or stale")
        details = evidence.details
        parsed = urlsplit(target.uri)
        endpoint = parsed.hostname or ""
        if parsed.port:
            endpoint += f":{parsed.port}"
        required = {
            "instance_id": target.instance_id,
            "database": target.database,
            "endpoint": endpoint,
            "authenticated_user": parsed.username,
        }
        if any(details.get(key) != value for key, value in required.items()):
            raise RestoreError("destination preflight identity does not match the authorized target")
        if any(details.get(key) is not value for key, value in self._REQUIRED_TRUE.items()):
            raise RestoreError("destination preflight security gates failed")
        version = details.get("mongo_version")
        if not isinstance(version, str) or not version.strip():
            raise RestoreError("destination preflight has no verified MongoDB version")
        return {
            **required,
            "empty": details["destination_empty"],
            "isolated": details["isolated"],
            "api_active": details["api_active"],
            "worker_active": details["worker_active"],
            "maintenance_active": details["maintenance_active"],
            "source_reachable": details["source_reachable"],
            "credential_valid": details["credential_valid"],
            "restore_role_minimal": details["restore_role_minimal"],
            "mongo_version": version,
            "preflight_observed_at": evidence.observed_at.astimezone(timezone.utc).isoformat(),
        }


def build_isolated_restore(
    *,
    preflight_provider: RestorePreflightEvidenceProvider,
    **restore_options,
) -> IsolatedBackupRestore:
    """Construct the approved restore component with B4's typed evidence source."""
    if "preflight" in restore_options:
        raise TypeError("preflight is supplied only through preflight_provider")
    return IsolatedBackupRestore(
        preflight=VerifiedRestorePreflight(preflight_provider),
        **restore_options,
    )


class RestoreValidationFactory(Protocol):
    def __call__(self, *, target: dict) -> RestoredMongoValidator: ...


class BackupRestoreWorkflow:
    """Thin orchestrator; security decisions remain in the existing components."""

    def __init__(
        self,
        *,
        restore: IsolatedBackupRestore,
        validator_factory: RestoreValidationFactory,
    ):
        if not isinstance(restore, IsolatedBackupRestore):
            raise TypeError("restore must be IsolatedBackupRestore")
        if not callable(validator_factory):
            raise TypeError("validator_factory must be callable")
        self.restore_component = restore
        self.validator_factory = validator_factory

    def restore_backup(
        self,
        backup: str | Path,
        target: RestoreTarget,
        *,
        confirmation: str,
        services_stopped: bool,
    ) -> dict:
        """Select and restore one explicitly named verified backup."""
        result = self.restore_component.restore(
            backup,
            target,
            confirmation=confirmation,
            services_stopped=services_stopped,
        )
        if (
            result.get("status") != "completed"
            or result.get("processing_enabled") is not False
            or result.get("target_instance_id") != target.instance_id
            or result.get("database") != target.database
            or not result.get("sha256")
        ):
            raise RestoreError("restore result is incomplete or ambiguous")
        logger.info(
            "Isolated restore completed: target=%s database=%s backup_sha256=%s",
            target.instance_id,
            target.database,
            hashlib.sha256(str(result["sha256"]).encode()).hexdigest(),
        )
        return result

    @staticmethod
    def validation_target(
        target: RestoreTarget, restore_evidence: dict
    ) -> dict:
        """Bind validator construction to the exact durable restore result."""
        if (
            not isinstance(restore_evidence, dict)
            or restore_evidence.get("status") != "completed"
            or restore_evidence.get("processing_enabled") is not False
            or restore_evidence.get("target_instance_id") != target.instance_id
            or restore_evidence.get("database") != target.database
            or not isinstance(restore_evidence.get("sha256"), str)
            or not isinstance(restore_evidence.get("backup"), str)
            or not isinstance(restore_evidence.get("restore_lock_path"), str)
            or not isinstance(restore_evidence.get("restore_run_id"), str)
        ):
            raise RestoreError("durable restore evidence cannot authorize validation")
        return {
            "uri": target.uri,
            "instance_id": target.instance_id,
            "database": target.database,
            "source_instance_id": target.source_instance_id,
            "backup": restore_evidence["backup"],
            "backup_sha256": restore_evidence["sha256"],
            "restore_run_id": restore_evidence["restore_run_id"],
            "restore_lock_path": restore_evidence["restore_lock_path"],
            "processing_enabled": False,
        }

    async def validate(self, *, target: dict) -> dict:
        """Run the existing read-only integrity/inventory validator."""
        validator = self.validator_factory(target=target)
        if not isinstance(validator, RestoredMongoValidator):
            raise TypeError("validator_factory did not return RestoredMongoValidator")
        report = await validator.validate()
        if report.get("processing_enabled") is not False:
            raise RestoreValidationError("validation attempted to enable processing")
        return report

    async def approve(
        self, *, target: dict, validation_id: str, confirmation: str
    ) -> dict:
        """Require an explicit per-validation confirmation; never starts workers."""
        validator = self.validator_factory(target=target)
        if not isinstance(validator, RestoredMongoValidator):
            raise TypeError("validator_factory did not return RestoredMongoValidator")
        result = await validator.approve(validation_id, confirmation=confirmation)
        if (
            result.get("status") != "approved_for_manual_resume"
            or result.get("validation_id") != validation_id
            or result.get("processing_enabled") is not False
        ):
            raise RestoreValidationError("manual resume approval result is invalid")
        return result
