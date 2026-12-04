"""Internal restore → validation → explicit manual-resume approval composition."""
from __future__ import annotations

import asyncio
import json
import hashlib
import logging
import os
import signal
import subprocess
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
    RestoreValidationError,
)
from src.maintenance.restore_context import RestoreContext
from src.maintenance.backup_dump import _sanitize_diagnostic
from src.maintenance.offline_maintenance import read_journal

logger = logging.getLogger(__name__)


def _restore_recovery_pending(evidence_path: str | Path, target: dict) -> bool:
    """Derive the recovery gate from matching durable evidence and journal."""
    evidence_path = Path(evidence_path)
    journal_path = evidence_path.with_suffix(evidence_path.suffix + ".journal.jsonl")
    try:
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))
        records = read_journal(journal_path)
    except (OSError, ValueError, RuntimeError):
        return True
    run_id = target.get("restore_run_id")
    if (
        not isinstance(evidence, dict)
        or evidence.get("status") != "completed"
        or evidence.get("processing_enabled") is not False
        or evidence.get("restore_run_id") != run_id
        or evidence.get("target_instance_id") != target.get("instance_id")
        or evidence.get("database") != target.get("database")
        or evidence.get("backup") != target.get("backup")
        or evidence.get("sha256") != target.get("backup_sha256")
        or evidence.get("restore_lock_path")
        != str(Path(target.get("restore_lock_path", "")).resolve())
        or not isinstance(run_id, str)
        or not run_id
    ):
        return True
    starts = [
        record for record in records
        if record.get("event") == "run_started"
        and record.get("operation") == "isolated_restore"
    ]
    matching_starts = [record for record in starts if record.get("run_id") == run_id]
    completions = [
        record for record in records
        if record.get("event") == "restore_completed"
        and record.get("run_id") == run_id
    ]
    if (
        not starts
        or starts[-1].get("run_id") != run_id
        or len(matching_starts) != 1
        or len(completions) != 1
        or completions[0].get("target_instance_id") != target.get("instance_id")
        or completions[0].get("database") != target.get("database")
        or completions[0].get("backup") != target.get("backup")
        or completions[0].get("backup_sha256") != target.get("backup_sha256")
        or completions[0].get("sequence", -1)
        <= matching_starts[0].get("sequence", -1)
        or any(
            record.get("run_id") == run_id
            and record.get("event") in {
                "restore_termination_unconfirmed",
                "restore_evidence_write_failed",
            }
            for record in records
        )
    ):
        return True
    return False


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

    def inspect(
        self, target: RestoreTarget, *, require_destination_empty: bool = True
    ) -> dict:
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
        if type(details.get("destination_empty")) is not bool:
            raise RestoreError("destination-empty preflight evidence is invalid")
        if require_destination_empty and details["destination_empty"] is not True:
            raise RestoreError("destination preflight security gates failed")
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
            "recovery_pending": details.get("recovery_pending"),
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


class RestoreValidationExecutor(Protocol):
    async def validate(self) -> dict: ...
    async def approve(self, validation_id: str, *, confirmation: str) -> dict: ...


class RestoreValidationFactory(Protocol):
    def __call__(self, *, target: dict) -> RestoreValidationExecutor: ...


class RestoreContextValidationFactory:
    """Create a validator proxy whose Motor/validation work runs in restore_context.

    Docker inspection remains in the WSL coordinator. The child enters only the
    context container's network namespace, drops supplementary groups/capabilities,
    and executes the existing validator against the shared host paths.
    """

    def __init__(
        self,
        context: RestoreContext,
        *,
        python: str,
        repository_root: str | Path,
        operator_uid: int,
        operator_gid: int,
        evidence_path: str | Path,
        report_path: str | Path,
        audit_journal_path: str | Path,
        operator_lock_path: str | Path,
        preflight_provider: RestorePreflightEvidenceProvider,
        allowlist: set[str],
        read_only_uri: str,
        read_only_role: str,
        timeout_seconds: float = 900,
        docker_socket: str | Path = "/run/docker-stage6/docker.sock",
        nsenter: str = "nsenter",
        setpriv: str = "setpriv",
    ):
        if not isinstance(context, RestoreContext):
            raise TypeError("context must be a verified RestoreContext")
        if not isinstance(python, str) or not python:
            raise ValueError("a Python executable is required")
        if (
            type(operator_uid) is not int or type(operator_gid) is not int
            or operator_uid < 1 or operator_gid < 1
        ):
            raise ValueError("restore-context execution requires a non-root operator UID/GID")
        if not isinstance(read_only_role, str) or not read_only_role:
            raise ValueError("the approved read-only Mongo role is required")
        if (
            preflight_provider is None
            or not callable(getattr(preflight_provider, "inspect", None))
        ):
            raise TypeError("a live RestorePreflightEvidenceProvider is required")
        if (
            not isinstance(allowlist, (set, frozenset))
            or not allowlist
            or any(not isinstance(value, str) or not value for value in allowlist)
        ):
            raise ValueError("the approved restore destination allowlist is required")
        if (
            not isinstance(read_only_uri, str)
            or not read_only_uri.startswith("mongodb://")
            or any(char in read_only_uri for char in "\r\n\x00")
        ):
            raise ValueError("a separate read-only MongoDB URI is required")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or timeout_seconds <= 0
        ):
            raise ValueError("restore validation timeout must be positive")
        self.context = context
        self.python = python
        self.repository_root = Path(repository_root).resolve()
        self.operator_uid = operator_uid
        self.operator_gid = operator_gid
        self.evidence_path = Path(evidence_path).resolve()
        self.report_path = Path(report_path).resolve()
        self.audit_journal_path = Path(audit_journal_path).resolve()
        self.operator_lock_path = Path(operator_lock_path).resolve()
        restore_journal_path = self.evidence_path.with_suffix(
            self.evidence_path.suffix + ".journal.jsonl"
        )
        if len({
            self.evidence_path, restore_journal_path, self.report_path,
            self.audit_journal_path, self.operator_lock_path,
        }) != 5:
            raise ValueError("restore-context evidence, report, journal and lock paths must be distinct")
        self.read_only_role = read_only_role
        self.preflight_provider = preflight_provider
        self.allowlist = frozenset(allowlist)
        self.read_only_uri = read_only_uri
        self.timeout_seconds = timeout_seconds
        self.docker_socket = str(docker_socket)
        self.nsenter = nsenter
        self.setpriv = setpriv

    def __call__(self, *, target: dict):
        if (
            not isinstance(target, dict)
            or target.get("processing_enabled") is not False
            or target.get("instance_id") not in self.allowlist
            or target.get("restore_lock_path") is None
            or Path(target["restore_lock_path"]).resolve() != self.operator_lock_path
            or target.get("backup") is None
            or target.get("backup_sha256") is None
            or target.get("restore_run_id") is None
        ):
            raise RestoreValidationError("restore context target is not bound to durable restore evidence")
        return _RestoreContextValidator(self, dict(target))

    def require_restore_resources(self, restore: IsolatedBackupRestore) -> None:
        """Refuse composition unless validation uses restore's physical evidence and lock."""
        if (
            Path(restore.evidence_path).resolve() != self.evidence_path
            or Path(restore.lock_path).resolve() != self.operator_lock_path
            or Path(restore.restore_journal_path).resolve()
            != self.evidence_path.with_suffix(
                self.evidence_path.suffix + ".journal.jsonl"
            )
        ):
            raise ValueError(
                "restore-context validation must share the restore evidence, journal and lock"
            )

    async def _invoke(self, target: dict, *, action: str, validation_id=None,
                      confirmation=None):
        facts = self.context.inspect()
        source_uri = target.get("uri")
        parsed_source = urlsplit(source_uri or "")
        mongo_network = facts["mongo"]["NetworkSettings"]["Networks"][
            self.context.network
        ]
        restore_hosts = {
            facts["target_ip"].lower(),
            str(facts["mongo"].get("Name", "")).lstrip("/").lower(),
            *(
                str(alias).lower()
                for alias in mongo_network.get("Aliases", ())
            ),
        }
        if parsed_source.hostname is None or parsed_source.hostname.lower() not in restore_hosts:
            raise RestoreValidationError(
                "restore URI does not identify the inspected destination Mongo"
            )
        try:
            if target["instance_id"] not in self.allowlist:
                raise RestoreValidationError("restore destination is not allowlisted")
            restore_target = RestoreTarget(
                uri=source_uri,
                database=target["database"],
                instance_id=target["instance_id"],
                allowlisted_instance_id=target["instance_id"],
                isolated=True,
                source_instance_id=target["source_instance_id"],
            )
            normalized_preflight = VerifiedRestorePreflight(
                self.preflight_provider
            ).inspect(restore_target, require_destination_empty=False)
        except Exception:
            raise RestoreValidationError(
                "live restore-context preflight evidence is unavailable"
            ) from None
        expected_restore_endpoint = parsed_source.hostname or ""
        if parsed_source.port:
            expected_restore_endpoint += f":{parsed_source.port}"
        details = normalized_preflight
        reported_recovery_pending = details.get("recovery_pending")
        if type(reported_recovery_pending) is not bool:
            details["recovery_pending"] = _restore_recovery_pending(
                self.evidence_path, target
            )
        expected_facts = {
            "instance_id": target["instance_id"],
            "database": target["database"],
            "endpoint": expected_restore_endpoint,
            "authenticated_user": parsed_source.username,
            "isolated": True,
            "source_reachable": False,
            "api_active": False,
            "worker_active": False,
            "maintenance_active": False,
            "recovery_pending": False,
            "credential_valid": True,
            "restore_role_minimal": True,
        }
        if any(
            details.get(name) != value
            for name, value in expected_facts.items()
            if name not in {
                "isolated", "source_reachable", "api_active", "worker_active",
                "maintenance_active", "recovery_pending", "credential_valid",
                "restore_role_minimal",
            }
        ) or any(
            type(details.get(name)) is not bool or details.get(name) is not value
            for name, value in expected_facts.items()
            if name in {
                "isolated", "source_reachable", "api_active", "worker_active",
                "maintenance_active", "recovery_pending", "credential_valid",
                "restore_role_minimal",
            }
        ):
            raise RestoreValidationError(
                "restore-context preflight identity or isolation evidence changed"
            )
        pid = facts.get("context_pid")
        if type(pid) is not int or pid <= 0:
            raise RestoreValidationError("restore context process identity is unavailable")
        try:
            expected_netns = os.readlink(f"/proc/{pid}/ns/net")
        except OSError as error:
            raise RestoreValidationError("restore context network namespace is unavailable") from error
        validation_target = dict(target)
        validation_target["uri"] = self.read_only_uri
        parsed_read_only = urlsplit(self.read_only_uri)
        if (
            parsed_read_only.hostname != facts["target_ip"]
            or not parsed_read_only.username
            or parsed_read_only.username == parsed_source.username
            or parsed_read_only.path.lstrip("/") != target["database"]
        ):
            raise RestoreValidationError("read-only validation URI targets a different database")
        request = {
            "action": action,
            "target": validation_target,
            "context": {
                "network": self.context.network,
                "target_ip": facts["target_ip"],
                "network_internal": facts["network"].get("Internal") is True,
                "network_members": facts["network_members"],
                "expected_netns": expected_netns,
                "read_only_role": self.read_only_role,
                "allowlist": sorted(self.allowlist),
                "restore_preflight": {
                    name: details[name]
                    for name in (
                        "isolated", "source_reachable", "api_active",
                        "worker_active", "maintenance_active", "recovery_pending",
                    )
                },
                "docker_socket": self.docker_socket,
                "evidence_path": str(self.evidence_path),
                "report_path": str(self.report_path),
                "audit_journal_path": str(self.audit_journal_path),
                "operator_lock_path": str(self.operator_lock_path),
            },
            "validation_id": validation_id,
            "confirmation": confirmation,
        }
        command = [
            self.nsenter, "--target", str(pid), "--net", "--",
            self.setpriv, f"--reuid={self.operator_uid}",
            f"--regid={self.operator_gid}", "--clear-groups",
            "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
            "--no-new-privs", self.python, "-m",
            "src.maintenance.restore_validation_context",
        ]
        environment = {
            key: value
            for key, value in os.environ.items()
            if key in {
                "PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "VIRTUAL_ENV",
                "UV_PROJECT_ENVIRONMENT", "LD_LIBRARY_PATH",
            }
        }
        environment["PYTHONPATH"] = str(self.repository_root)
        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                cwd=self.repository_root,
                env=environment,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise RestoreValidationError("could not enter the approved restore context") from error
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(json.dumps(request).encode("utf-8")),
                timeout=self.timeout_seconds,
            )
        except (asyncio.CancelledError, TimeoutError):
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (OSError, AttributeError):
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            try:
                await asyncio.wait_for(process.wait(), timeout=5)
            except BaseException:
                pass
            raise RestoreValidationError(
                "restore-context validation was cancelled or timed out; inspect shared lock and journal"
            ) from None
        if process.returncode:
            message = _sanitize_diagnostic(stderr[-4096:], self.read_only_uri)
            raise RestoreValidationError(
                "restore-context validation failed"
                + (f": {message}" if message else "")
            )
        marker = b"RESTORE_VALIDATION_RESULT="
        rows = [line[len(marker):] for line in stdout.splitlines() if line.startswith(marker)]
        if len(rows) != 1:
            raise RestoreValidationError("restore-context child returned an ambiguous result")
        try:
            result = json.loads(rows[0])
        except (TypeError, ValueError) as error:
            raise RestoreValidationError("restore-context child returned invalid structured evidence") from error
        if not isinstance(result, dict) or result.get("processing_enabled") is not False:
            raise RestoreValidationError("restore-context result is invalid or enables processing")
        # Recheck Docker-owned context identity after the child exits. No helper
        # process may have changed network membership during validation/approval.
        self.context.inspect()
        return result


class _RestoreContextValidator:
    def __init__(self, factory: RestoreContextValidationFactory, target: dict):
        self.factory = factory
        self.target = target

    async def validate(self) -> dict:
        return await self.factory._invoke(self.target, action="validate")

    async def approve(self, validation_id: str, *, confirmation: str) -> dict:
        return await self.factory._invoke(
            self.target,
            action="approve",
            validation_id=validation_id,
            confirmation=confirmation,
        )


def _require_validation_executor(value):
    if not callable(getattr(value, "validate", None)) or not callable(
        getattr(value, "approve", None)
    ):
        raise TypeError("validator factory did not return a restore validator")
    return value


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
        require_resources = getattr(validator_factory, "require_restore_resources", None)
        if callable(require_resources):
            require_resources(restore)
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
        validator = _require_validation_executor(self.validator_factory(target=target))
        report = await validator.validate()
        if report.get("processing_enabled") is not False:
            raise RestoreValidationError("validation attempted to enable processing")
        return report

    async def approve(
        self, *, target: dict, validation_id: str, confirmation: str
    ) -> dict:
        """Require an explicit per-validation confirmation; never starts workers."""
        validator = _require_validation_executor(self.validator_factory(target=target))
        result = await validator.approve(validation_id, confirmation=confirmation)
        if (
            result.get("status") != "approved_for_manual_resume"
            or result.get("validation_id") != validation_id
            or result.get("processing_enabled") is not False
        ):
            raise RestoreValidationError("manual resume approval result is invalid")
        return result
