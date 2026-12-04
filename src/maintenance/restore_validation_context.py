"""Private child entrypoint for restore-context Motor validation and approval."""
from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit


_WRITE_ACTIONS = {
    "insert", "update", "remove", "createIndex", "dropIndex",
    "createCollection", "dropCollection", "dropDatabase", "createUser",
    "updateUser", "grantRole", "revokeRole", "shutdown",
}
_REPORT_FIELDS = (
    "validation_id", "generated_at", "instance_id", "database", "backup",
    "backup_sha256", "restore_run_id", "counts", "collections", "indexes",
    "anomaly_counts", "legitimate_pending_counts", "inventory_sha256",
    "report_sha256", "duration_seconds", "result", "eligible_for_approval",
    "processing_enabled",
)


class _ContextPreflight:
    def __init__(self, facts: dict):
        self.facts = facts

    async def inspect(self, target, *, db, gridfs_db):
        from src.maintenance.restore_validation import RestoreValidationError

        facts = self.facts
        parsed = urlsplit(target.get("uri", ""))
        expected_user = parsed.username
        actual_endpoint = db.client.address
        if isinstance(actual_endpoint, list):
            actual_endpoint = tuple(actual_endpoint)
        expected_endpoint = (facts["target_ip"], parsed.port or 27017)
        if (
            db.name != target.get("database")
            or actual_endpoint != expected_endpoint
            or gridfs_db is not db
            or gridfs_db.client is not db.client
        ):
            raise RestoreValidationError("effective restore destination identity mismatch")
        if facts.get("network_internal") is not True:
            raise RestoreValidationError("restore destination network is not isolated")
        if len(facts.get("network_members", ())) != 2:
            raise RestoreValidationError("restore destination network membership changed")
        preflight = facts.get("restore_preflight", {})
        if (
            preflight.get("isolated") is not True
            or preflight.get("source_reachable") is not False
            or preflight.get("api_active") is not False
            or preflight.get("worker_active") is not False
            or preflight.get("maintenance_active") is not False
            or preflight.get("recovery_pending") is not False
        ):
            raise RestoreValidationError("fresh infrastructure preflight no longer authorizes validation")

        auth = (await db.command("connectionStatus", showPrivileges=True))["authInfo"]
        users = auth.get("authenticatedUsers", [])
        actual_user = next(
            (user["user"] for user in users if user.get("db") == db.name),
            None,
        )
        privileges = auth.get("authenticatedUserPrivileges", [])
        actions = {action for privilege in privileges for action in privilege.get("actions", [])}
        roles = auth.get("authenticatedUserRoles", [])
        if (
            actual_user != expected_user
            or not privileges
            or actions.intersection(_WRITE_ACTIONS)
            or len(roles) != 1
            or roles[0].get("role") != facts.get("read_only_role")
            or roles[0].get("db") != db.name
        ):
            raise RestoreValidationError("effective restore identity is not the approved read-only role")

        return {
            "instance_id": target["instance_id"],
            "database": target["database"],
            "isolated": preflight["isolated"],
            "source_reachable": preflight["source_reachable"],
            "api_active": preflight["api_active"],
            "worker_active": preflight["worker_active"],
            "maintenance_active": preflight["maintenance_active"],
            "recovery_pending": preflight["recovery_pending"],
            "authenticated_user": actual_user,
            "read_only_role": True,
            "effective_database": db.name,
            "effective_endpoint": f"{parsed.hostname}:{parsed.port or 27017}",
            "effective_user": actual_user,
            "effective_db": db,
            "effective_gridfs_db": gridfs_db,
            "effective_client": db.client,
            "endpoint": f"{parsed.hostname}:{parsed.port or 27017}",
        }


async def _execute(request: dict) -> dict:
    from motor.motor_asyncio import AsyncIOMotorClient
    from src.maintenance.restore_validation import RestoredMongoValidator
    from src.repository.gridfs_repository import GridFSRepository

    target = request["target"]
    context = request["context"]
    if (
        request.get("action") not in {"validate", "approve"}
        or target.get("processing_enabled") is not False
        or target.get("backup_sha256") is None
        or target.get("restore_run_id") is None
        or target.get("instance_id") not in context.get("allowlist", ())
    ):
        raise ValueError("restore-context request is not bound to completed restore evidence")
    if os.readlink("/proc/self/ns/net") != context["expected_netns"]:
        raise RuntimeError("restore validation did not enter the authorized network namespace")
    if os.geteuid() == 0 or os.environ.get("DOCKER_HOST"):
        raise RuntimeError("restore validation retained privileged infrastructure access")
    status = Path("/proc/self/status").read_text(encoding="ascii").splitlines()
    cap_eff = next(line.split()[1] for line in status if line.startswith("CapEff:"))
    no_new_privs = next(line.split()[1] for line in status if line.startswith("NoNewPrivs:"))
    if int(cap_eff, 16) != 0 or no_new_privs != "1":
        raise RuntimeError("restore validation retained capabilities")
    docker_socket = Path(context["docker_socket"])
    if docker_socket.exists() and os.access(docker_socket, os.R_OK | os.W_OK):
        raise RuntimeError("restore validation can access the Docker socket")

    client = AsyncIOMotorClient(
        target["uri"],
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=3000,
    )
    try:
        db = client[target["database"]]
        await db.command("ping")
        target["uri"] = request["target"]["uri"]
        validator = RestoredMongoValidator(
            db=db,
            target=target,
            allowlist=set(context["allowlist"]),
            evidence_path=context["evidence_path"],
            report_path=context["report_path"],
            audit_journal_path=context["audit_journal_path"],
            operator_lock_path=context["operator_lock_path"],
            preflight=_ContextPreflight(context),
            gridfs=GridFSRepository(db),
        )
        if request["action"] == "validate":
            report = await validator.validate()
            return {key: report.get(key) for key in _REPORT_FIELDS}
        return await validator.approve(
            request["validation_id"],
            confirmation=request["confirmation"],
        )
    finally:
        client.close()


def main() -> int:
    try:
        request = json.load(sys.stdin)
        result = asyncio.run(_execute(request))
        if not isinstance(result, dict) or result.get("processing_enabled") is not False:
            raise RuntimeError("restore-context operation returned invalid evidence")
        print("RESTORE_VALIDATION_RESULT=" + json.dumps(result, sort_keys=True))
        return 0
    except BaseException as error:
        # Deliberately omit exception text: it can contain a Mongo URI or data.
        print(
            "RESTORE_VALIDATION_ERROR="
            + json.dumps({
                "error_type": type(error).__name__,
                "processing_enabled": False,
            }, sort_keys=True),
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
