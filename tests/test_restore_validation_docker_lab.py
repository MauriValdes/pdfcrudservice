"""Opt-in real Motor/GridFS restore-validation lab; synthetic evidence only."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import secrets
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit

import pytest
from bson import ObjectId

from src.maintenance.offline_maintenance import DurableJournal, Phase
from tests import restore_validation_context_probe as probe


pytestmark = [pytest.mark.integration, pytest.mark.docker_lab]
LAB_ENV = "PDF_RESTORE_VALIDATION_DOCKER_LAB"


def _js(value):
    return json.dumps(value, ensure_ascii=True)


def _oid(value: ObjectId) -> str:
    return f"ObjectId({_js(str(value))})"


def _bin(data: bytes) -> str:
    import base64
    return f"BinData(0,{_js(base64.b64encode(data).decode('ascii'))})"


def _synthetic_pdf(label: str) -> bytes:
    stream = (
        b"BT /F1 12 Tf (" + label.encode("ascii") + b" "
        + b"A" * 1350 + b") Tj ET\n"
    )
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"endstream",
    ]
    data = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for number, obj in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(f"{number} 0 obj\n".encode() + obj + b"\nendobj\n")
    xref_offset = len(data)
    data.extend(f"xref\n0 {len(offsets)}\n".encode())
    data.extend(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        data.extend(f"{offset:010d} 00000 n \n".encode())
    data.extend(
        f"trailer\n<< /Size {len(offsets)} /Root 1 0 R >>\n"
        f"startxref\n{xref_offset}\n%%EOF\n".encode()
    )
    return bytes(data)


def _fixture_rows():
    rows = []
    now = datetime.now(timezone.utc)
    for index in range(5):
        doc_id, file_id = ObjectId(), ObjectId()
        payload = _synthetic_pdf(f"pending-{index}")
        checksum = hashlib.sha256(payload).hexdigest()
        rows.append({
            "kind": "pending", "doc_id": doc_id, "file_id": file_id,
            "filename": f"pending-{index}.pdf", "payload": payload,
            "checksum": checksum, "created": now,
        })
    doc_id, file_id = ObjectId(), ObjectId()
    payload = _synthetic_pdf("expired-processing")
    rows.append({
        "kind": "processing", "doc_id": doc_id, "file_id": file_id,
        "filename": "expired-processing.pdf", "payload": payload,
        "checksum": hashlib.sha256(payload).hexdigest(), "created": now,
        "owner": "fixture-upload-owner", "upload_fence": "fixture-upload-fence",
    })
    rows.append({
        "kind": "completed-cleaned", "doc_id": ObjectId(), "file_id": ObjectId(),
        "filename": "original-cleaned.pdf", "payload": b"", "checksum":
            hashlib.sha256(b"completed-result").hexdigest(), "created": now,
    })
    return rows


def _fixture_script(database: str, root_uri: str, rows: list[dict]) -> str:
    docs, files, chunks = [], [], []
    for row in rows:
        doc_id, file_id = _oid(row["doc_id"]), _oid(row["file_id"])
        created_ms = int(row["created"].timestamp() * 1000)
        date = f"new Date({created_ms})"
        if row["kind"] == "completed-cleaned":
            docs.append(
                f"""{{_id:{doc_id},filename:{_js(row['filename'])},status:"completed",
                  checksum:{_js(row['checksum'])},size_bytes:17,file_id:{file_id},
                  created_at:{date},updated_at:{date},completed_at:{date},page_count:1,
                  content_type:"text/plain",content:"completed-result",
                  original_cleanup_status:"completed",original_deleted_at:{date}}}"""
            )
            continue
        metadata = {
            "document_id": str(row["doc_id"]),
            "checksum": row["checksum"],
        }
        if row["kind"] == "processing":
            metadata.update(
                upload_owner_id=row["owner"],
                upload_fencing_token=row["upload_fence"],
            )
        chunk_size = 512
        payload = row["payload"]
        file_metadata = (
            "{document_id:" + _js(metadata["document_id"])
            + ",checksum:" + _js(metadata["checksum"])
        )
        if row["kind"] == "processing":
            file_metadata += (
                ",upload_owner_id:" + _js(row["owner"])
                + ",upload_fencing_token:" + _js(row["upload_fence"])
            )
        file_metadata += "}"
        files.append(
            f"""{{_id:{file_id},filename:{_js(row['filename'])},
              length:{len(payload)},chunkSize:{chunk_size},uploadDate:{date},
              metadata:{file_metadata}}}"""
        )
        for n, offset in enumerate(range(0, len(payload), chunk_size)):
            chunks.append(
                f"""{{_id:ObjectId(),files_id:{file_id},n:{n},
                  data:{_bin(payload[offset:offset + chunk_size])}}}"""
            )
        fields = ""
        if row["kind"] == "processing":
            fields = f""",
              worker_id:"fixture-worker",fencing_token:"fixture-worker-fence",
              processing_cycle_id:"fixture-cycle",
              processing_cycle_started_at:new Date({created_ms - 300000}),
              lease_until:new Date({created_ms - 60000}),
              heartbeat_at:new Date({created_ms - 30000}),
              upload_owner_id:{_js(row['owner'])},
              upload_fencing_token:{_js(row['upload_fence'])}"""
        docs.append(
            f"""{{_id:{doc_id},filename:{_js(row['filename'])},status:{_js(row['kind'])},
              checksum:{_js(row['checksum'])},size_bytes:{len(payload)},file_id:{file_id},
              created_at:{date},updated_at:{date},attempt_count:0{fields}}}"""
        )
    return f"""
const client=new Mongo({_js(root_uri)}); const d=client.getDB({_js(database)});
for (const name of ["processed_pdfs","fs.files","fs.chunks"]) {{
  const c=d.getCollection(name); c.deleteMany({{}});
}}
for (const [name,index] of [
  ["processed_pdfs","checksum_unique"],["processed_pdfs","pending_jobs_idx"],
  ["processed_pdfs","expired_leases_idx"],["fs.files","filename_1_uploadDate_1"],
  ["fs.chunks","files_id_1_n_1"]
]) {{ try {{ d.getCollection(name).dropIndex(index); }} catch (_) {{}} }}
d.processed_pdfs.createIndex({{checksum:1}},{{name:"checksum_unique",unique:true}});
d.processed_pdfs.createIndex({{status:1,next_retry_at:1,created_at:1}},{{name:"pending_jobs_idx"}});
d.processed_pdfs.createIndex({{status:1,lease_until:1}},{{name:"expired_leases_idx"}});
d.getCollection("fs.files").createIndex({{filename:1,uploadDate:1}},{{name:"filename_1_uploadDate_1"}});
d.getCollection("fs.chunks").createIndex({{files_id:1,n:1}},{{name:"files_id_1_n_1",unique:true}});
d.processed_pdfs.insertMany([{",".join(docs)}]);
{"d.getCollection('fs.files').insertMany([" + ",".join(files) + "]);" if files else ""}
{"d.getCollection('fs.chunks').insertMany([" + ",".join(chunks) + "]);" if chunks else ""}
print("FIXTURE_RESET_OK");
"""


def _setup_users_script(database, root_uri, auditor, auditor_password,
                        writer, writer_password, alternate, alternate_user,
                        alternate_password):
    return f"""
const client=new Mongo({_js(root_uri)});
const d=client.getDB({_js(database)});
let r=d.runCommand({{createRole:"restore_validation_auditor",roles:[],privileges:[
  {{resource:{{db:{_js(database)},collection:""}},actions:["listCollections"]}},
  ...["processed_pdfs","fs.files","fs.chunks"].map(collection =>
    ({{resource:{{db:{_js(database)},collection}},actions:["find","listIndexes"]}}))
]}});
if(!r.ok && r.codeName!=="RoleAlreadyExists") throw new Error("auditor role bootstrap failed");
r=d.runCommand({{createUser:{_js(auditor)},pwd:{_js(auditor_password)},
  roles:[{{role:"restore_validation_auditor",db:{_js(database)}}}]}});
if(!r.ok && r.codeName!=="DuplicateKey") throw new Error("auditor user bootstrap failed");
r=d.runCommand({{createUser:{_js(writer)},pwd:{_js(writer_password)},
  roles:[{{role:"readWrite",db:{_js(database)}}}]}});
if(!r.ok && r.codeName!=="DuplicateKey") throw new Error("writer user bootstrap failed");
const alt=client.getDB({_js(alternate)});
r=alt.runCommand({{createRole:"restore_validation_auditor",roles:[],privileges:[
  {{resource:{{db:{_js(alternate)},collection:""}},actions:["listCollections"]}},
  ...["processed_pdfs","fs.files","fs.chunks"].map(collection =>
    ({{resource:{{db:{_js(alternate)},collection}},actions:["find","listIndexes"]}}))
]}});
if(!r.ok && r.codeName!=="RoleAlreadyExists") throw new Error("alternate role bootstrap failed");
r=alt.runCommand({{createUser:{_js(alternate_user)},pwd:{_js(alternate_password)},
  roles:[{{role:"restore_validation_auditor",db:{_js(alternate)}}}]}});
if(!r.ok && r.codeName!=="DuplicateKey") throw new Error("alternate user bootstrap failed");
print("AUDIT_IDENTITIES_READY");
"""


def _child():
    """Auditor-only subprocess entrypoint; no Docker socket or write privilege."""
    action = os.environ["LAB_ACTION"]
    config = json.loads(Path(os.environ["LAB_OPERATION_CONFIG"]).read_text())
    facts_path = Path(os.environ["LAB_FACTS"])
    expected_netns = os.environ["LAB_NETNS"]
    if os.readlink("/proc/self/ns/net") != expected_netns:
        raise RuntimeError("auditor did not enter its designated network namespace")
    if os.geteuid() == 0:
        raise RuntimeError("auditor retained uid 0")
    status_lines = Path("/proc/self/status").read_text().splitlines()
    cap_eff = next(line.split()[1] for line in status_lines if line.startswith("CapEff:"))
    no_new_privs = next(line.split()[1] for line in status_lines if line.startswith("NoNewPrivs:"))
    if int(cap_eff, 16) != 0 or no_new_privs != "1":
        raise RuntimeError("auditor retained capabilities or privilege escalation")
    sock = Path(probe.SOCKET.removeprefix("unix://"))
    if sock.exists() and os.access(sock, os.R_OK | os.W_OK):
        raise RuntimeError("auditor can access the isolated Docker socket")
    if os.environ.get("DOCKER_HOST"):
        raise RuntimeError("DOCKER_HOST leaked into the auditor")

    from bson import BSON
    from pymongo import monitoring
    from pymongo.errors import OperationFailure, ServerSelectionTimeoutError
    from src.maintenance.offline_maintenance import DurableJournal, Phase
    from src.maintenance.restore_validation import (
        RestoreValidationError, RestoredMongoValidator,
    )
    from src.repository.gridfs_repository import GridFSRepository
    from motor.motor_asyncio import AsyncIOMotorClient

    uri = os.environ["LAB_URI"]
    effective_database = os.environ.get(
        "LAB_EFFECTIVE_DATABASE", config["database"],
    )
    parsed = urlsplit(uri)
    username = parsed.username
    endpoint = f"{parsed.hostname}:{parsed.port or 27017}"
    monitor_events = []

    class ReadMonitor(monitoring.CommandListener):
        _writes = {
            "insert", "update", "delete", "findandmodify", "createindexes",
            "drop", "dropindexes", "dropdatabase", "create", "collmod",
            "renamecollection", "createuser", "updateuser", "grantrole",
            "revokerole",
        }
        def started(self, event):
            if event.command_name.lower() in self._writes:
                monitor_events.append(event.command_name)
        def succeeded(self, event): pass
        def failed(self, event): pass

    class LivePreflight:
        async def inspect(self, target, *, db, gridfs_db):
            facts = json.loads(facts_path.read_text())
            actual_endpoint = db.client.address
            if isinstance(actual_endpoint, list):
                actual_endpoint = tuple(actual_endpoint)
            expected_endpoint = (facts["target_ip"], 27017)
            if actual_endpoint != expected_endpoint:
                raise RestoreValidationError("effective Mongo endpoint differs from target")
            if gridfs_db is not db or gridfs_db.client is not db.client:
                raise RestoreValidationError("GridFS and validator use different clients")
            if facts["target_id"] != target["instance_id"]:
                raise RestoreValidationError("target container identity mismatch")
            if facts["network_members"] != sorted(
                [facts["target_id"], facts["auditor_id"]]
            ):
                raise RestoreValidationError("unexpected service on destination network")
            auth = (await db.command("connectionStatus", showPrivileges=True))["authInfo"]
            users = auth["authenticatedUsers"]
            privileges = auth["authenticatedUserPrivileges"]
            actual_user = next(
                (row["user"] for row in users if row["db"] == db.name), None,
            )
            actions = {
                action for privilege in privileges for action in privilege["actions"]
            }
            forbidden = {
                "insert", "update", "remove", "createIndex", "dropIndex",
                "createCollection", "dropCollection", "dropDatabase",
                "createUser", "updateUser", "grantRole", "revokeRole", "shutdown",
            }
            roles = auth["authenticatedUserRoles"]
            role_ok = (
                actual_user == username
                and bool(privileges)
                and not actions.intersection(forbidden)
                and len(roles) == 1
                and roles[0]["role"] == "restore_validation_auditor"
                and roles[0]["db"] == db.name
            )
            if not role_ok:
                read_only = False
            else:
                read_only = True

            source_reachable = False
            source_client = AsyncIOMotorClient(
                os.environ["LAB_SOURCE_URI"], serverSelectionTimeoutMS=900,
                connectTimeoutMS=500,
            )
            try:
                await source_client.admin.command("ping")
                source_reachable = True
            except ServerSelectionTimeoutError:
                source_reachable = False
            finally:
                source_client.close()

            service_roles = set(facts["network_roles"])
            api_active = "api" in service_roles
            worker_active = "worker" in service_roles
            maintenance_active = "maintenance" in service_roles
            recovery_pending = bool(
                service_roles.intersection({"recovery", "maintenance"})
            )
            return {
                "instance_id": facts["target_id"],
                "database": target["database"],
                "isolated": facts["internal_network"] is True,
                "source_reachable": source_reachable,
                "api_active": api_active,
                "worker_active": worker_active,
                "maintenance_active": maintenance_active,
                "recovery_pending": recovery_pending,
                "endpoint": endpoint,
                "effective_endpoint": endpoint,
                "authenticated_user": actual_user,
                "read_only_role": read_only,
                "effective_database": db.name,
                "effective_user": actual_user,
                "effective_db": db,
                "effective_gridfs_db": gridfs_db,
                "effective_client": db.client,
            }

    async def inventory(db):
        digest = hashlib.sha256()
        counts = {}
        for name in ("processed_pdfs", "fs.files", "fs.chunks"):
            rows = await db[name].find({}).sort("_id", 1).to_list(length=None)
            counts[name] = len(rows)
            for row in rows:
                digest.update(name.encode() + b"\0" + BSON.encode(row) + b"\n")
        return counts, digest.hexdigest()

    async def run_child():
        # Exercise the denied write independently of the validator monitor.
        if action == "write-probe":
            client = AsyncIOMotorClient(uri, serverSelectionTimeoutMS=2500)
            try:
                db = client[effective_database]
                await db.command("ping")
                auth = (await db.command("connectionStatus", showPrivileges=True))["authInfo"]
                actions = {
                    action for privilege in auth["authenticatedUserPrivileges"]
                    for action in privilege["actions"]
                }
                authenticated_user = next(
                    (
                        row["user"] for row in auth["authenticatedUsers"]
                        if row["db"] == effective_database
                    ),
                    None,
                )
                forbidden = {
                    "insert", "update", "remove", "createIndex", "dropIndex",
                    "createCollection", "dropCollection", "dropDatabase",
                    "createUser", "updateUser", "grantRole", "revokeRole", "shutdown",
                }
                if authenticated_user != username or actions.intersection(forbidden):
                    raise RuntimeError("effective auditor identity is not read-only")
                try:
                    await db["processed_pdfs"].insert_one({"_id": "readonly-probe"})
                except OperationFailure as error:
                    if error.code != 13:
                        raise
                    return {
                        "write_rejected": True, "error_code": error.code,
                        "user": authenticated_user, "database": db.name,
                        "privilege_actions": sorted(actions),
                        "effective_endpoint": client.address,
                        "uid": os.geteuid(), "cap_eff": cap_eff,
                        "no_new_privs": no_new_privs,
                        "docker_socket_access": False,
                    }
                raise RuntimeError("auditor write unexpectedly succeeded")
            finally:
                client.close()

        listener = ReadMonitor()
        client = AsyncIOMotorClient(uri, event_listeners=[listener], serverSelectionTimeoutMS=2500)
        try:
            db = client[effective_database]
            try:
                await db.command("ping")
            except Exception as error:
                return {
                    "accepted": False, "exception": type(error).__name__,
                    "message": probe.sanitize(str(error), os.environ),
                    "mongo_write_commands": list(monitor_events),
                }
            before_counts, before_digest = await inventory(db)
            target = {
                "instance_id": config["target_id"],
                "source_instance_id": config["source_id"],
                "database": config["database"],
                "uri": uri,
                "backup": config["backup"],
                "backup_sha256": config["backup_sha256"],
                "restore_lock_path": config["lock_path"],
            }
            validator = RestoredMongoValidator(
                db=db, target=target, allowlist={config["target_id"]},
                evidence_path=config["evidence_path"],
                report_path=config["report_path"],
                audit_journal_path=config["audit_path"],
                operator_lock_path=config["lock_path"],
                preflight=LivePreflight(), gridfs=GridFSRepository(db),
                batch_size=2,
            )
            try:
                if action == "validate":
                    report = await validator.validate()
                    output = {
                        "accepted": True,
                        "eligible_for_approval": report["eligible_for_approval"],
                        "result": report["result"],
                        "validation_id": report["validation_id"],
                        "instance_id": report["instance_id"],
                        "database": report["database"],
                        "backup_sha256": report["backup_sha256"],
                        "restore_run_id": report["restore_run_id"],
                        "counts": report["counts"],
                        "indexes": report["indexes"],
                        "anomaly_counts": report["anomaly_counts"],
                        "legitimate_pending_counts": report.get(
                            "legitimate_pending_counts", {},
                        ),
                        "processing_enabled": report["processing_enabled"],
                    }
                elif action == "approve":
                    output = await validator.approve(
                        os.environ["LAB_VALIDATION_ID"],
                        confirmation=os.environ["LAB_CONFIRMATION"],
                    )
                    output["accepted"] = True
                else:
                    raise RuntimeError(f"unknown child action: {action}")
            except Exception as error:
                output = {
                    "accepted": False,
                    "exception": type(error).__name__,
                    "message": probe.sanitize(str(error), os.environ),
                }
            after_counts, after_digest = await inventory(db)
            output["inventory_before"] = before_counts
            output["inventory_after"] = after_counts
            output["inventory_digest_before"] = before_digest
            output["inventory_digest_after"] = after_digest
            if monitor_events:
                output["accepted"] = False
                output["mongo_write_commands"] = list(monitor_events)
                output["monitor_violation"] = True
            else:
                output["mongo_write_commands"] = []
            return output
        finally:
            client.close()

    result = asyncio.run(run_child())
    print("RESTORE_VALIDATION_CHILD=" + json.dumps(result, sort_keys=True))


def _validate_child_output(stdout):
    line = next(
        (row[len("RESTORE_VALIDATION_CHILD="):] for row in stdout.splitlines()
         if row.startswith("RESTORE_VALIDATION_CHILD=")),
        None,
    )
    if line is None:
        raise RuntimeError("isolated validator child returned no structured result")
    return json.loads(line)


@pytest.mark.docker_lab
def test_real_restore_validation_on_disposable_isolated_mongodb(tmp_path):
    if os.environ.get(LAB_ENV) != "1":
        pytest.skip(f"set {LAB_ENV}=1 for the one-shot disposable lab")
    if os.environ.get("DOCKER_HOST") not in (None, probe.SOCKET):
        pytest.fail("laboratory must use the dedicated Stage 6 Docker socket")
    env = probe.ensure_stage6_docker()
    started = time.monotonic()
    token = secrets.token_hex(6)
    project = f"pdfcrud-restore-validation-{token}"
    database = f"restore_validation_{token}"
    alternate_database = f"restore_alternate_{token}"
    source_network, target_network = f"{project}-source-net", f"{project}-target-net"
    source_volume, target_volume = f"{project}-source-data", f"{project}-target-data"
    source_name, target_name, auditor_name = (
        f"{project}-source", f"{project}-target", f"{project}-auditor-netns",
    )
    root_user, audit_user, writer_user = (
        f"bootstrap_{token}", f"auditor_{token}", f"writer_{token}",
    )
    alternate_user = f"alternate_auditor_{token}"
    root_password, audit_password = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    writer_password, alternate_password = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    probe.SENSITIVE_VALUES.extend(
        (root_password, audit_password, writer_password, alternate_password)
    )
    root_uri = (
        f"mongodb://{root_user}:{root_password}@localhost:27017/admin?authSource=admin"
    )
    created_networks, created_volumes = [], []
    evidence = {
        "project": project, "image": probe.IMAGE,
        "synthetic_restore_evidence": True,
        "cases": {}, "cleanup": "pending", "result": "failed",
    }
    workspace = Path("/var/tmp") / project
    operation_path = workspace / "restore-operation.json"
    facts_path = workspace / "docker-facts.json"
    process_pid = None
    try:
        workspace.mkdir(mode=0o777)
        os.chmod(workspace, 0o777)
        for args in (
            ("ps", "-aq", "--filter", f"label={probe.LABEL}={project}"),
            ("network", "ls", "-q", "--filter", f"label={probe.LABEL}={project}"),
            ("volume", "ls", "-q", "--filter", f"label={probe.LABEL}={project}"),
        ):
            if probe.docker(env, *args).stdout.strip():
                raise RuntimeError("randomized disposable label collision")
        for network in (source_network, target_network):
            probe.docker(
                env, "network", "create", "--internal", "--label",
                f"{probe.LABEL}={project}", network,
            )
            created_networks.append(network)
        for volume in (source_volume, target_volume):
            probe.docker(
                env, "volume", "create", "--label", f"{probe.LABEL}={project}",
                volume,
            )
            created_volumes.append(volume)
        for name, network, volume, role in (
            (source_name, source_network, source_volume, "source"),
            (target_name, target_network, target_volume, "target-mongo"),
        ):
            probe.docker(
                env, "run", "--pull=never", "-d", "--name", name,
                "--network", network, "--label", f"{probe.LABEL}={project}",
                "--label", f"{probe.LABEL}.role={role}",
                "--mount", f"type=volume,src={volume},dst=/data/db",
                "-e", f"MONGO_INITDB_ROOT_USERNAME={root_user}",
                "-e", f"MONGO_INITDB_ROOT_PASSWORD={root_password}",
                probe.IMAGE, "--auth",
            )
            probe.wait_mongo(env, name, root_user, root_password)
        source = json.loads(probe.docker(env, "inspect", source_name).stdout)[0]
        target = json.loads(probe.docker(env, "inspect", target_name).stdout)[0]
        for item in (source, target):
            if item["NetworkSettings"]["Ports"]["27017/tcp"] is not None:
                raise RuntimeError("Mongo published a host port")
        target_ip = target["NetworkSettings"]["Networks"][target_network]["IPAddress"]
        source_ip = source["NetworkSettings"]["Networks"][source_network]["IPAddress"]
        source_uri = (
            f"mongodb://{root_user}:{root_password}@{source_ip}:27017/admin"
            "?authSource=admin&directConnection=true"
        )
        # Source liveness is checked from within its own isolated network.
        source_ping = (
            "const c=new Mongo(" + _js(root_uri) + ");"
            "if(c.getDB('admin').runCommand({ping:1}).ok!==1) quit(1);"
        )
        probe.mongo_eval(env, source_name, source_ping)

        audit_uri = (
            f"mongodb://{audit_user}:{audit_password}@{target_ip}:27017/{database}"
            f"?authSource={database}&directConnection=true"
        )
        writer_uri = (
            f"mongodb://{writer_user}:{writer_password}@{target_ip}:27017/{database}"
            f"?authSource={database}&directConnection=true"
        )
        alt_uri = (
            f"mongodb://{alternate_user}:{alternate_password}@{target_ip}:27017/"
            f"{alternate_database}?authSource={alternate_database}&directConnection=true"
        )
        probe.mongo_eval(
            env, target_name,
            _setup_users_script(
                database, root_uri, audit_user, audit_password,
                writer_user, writer_password, alternate_database, alternate_user,
                alternate_password,
            ),
        )
        rows = _fixture_rows()
        probe.mongo_eval(env, target_name, _fixture_script(database, root_uri, rows))

        probe.docker(
            env, "run", "--pull=never", "-d", "--name", auditor_name,
            "--network", target_network, "--label", f"{probe.LABEL}={project}",
            "--label", f"{probe.LABEL}.role=auditor", "--entrypoint", "sleep",
            probe.IMAGE, "infinity",
        )
        auditor = json.loads(probe.docker(env, "inspect", auditor_name).stdout)[0]
        process_pid = int(auditor["State"]["Pid"])
        netns = os.readlink(f"/proc/{process_pid}/ns/net")

        def docker_facts():
            current_target = json.loads(probe.docker(env, "inspect", target_name).stdout)[0]
            current_auditor = json.loads(probe.docker(env, "inspect", auditor_name).stdout)[0]
            target_net = json.loads(
                probe.docker(env, "network", "inspect", target_network).stdout
            )[0]
            source_net = json.loads(
                probe.docker(env, "network", "inspect", source_network).stdout
            )[0]
            if (
                current_target["State"]["Running"] is not True
                or current_target["Config"]["Image"] != probe.IMAGE
                or current_target["HostConfig"]["NetworkMode"] != target_network
            ):
                raise RuntimeError("authorized Mongo destination identity/state mismatch")
            if (
                source["State"]["Running"] is not True
                or source["Config"]["Image"] != probe.IMAGE
                or source["HostConfig"]["NetworkMode"] != source_network
            ):
                raise RuntimeError("synthetic source identity/state mismatch")
            members = sorted(target_net["Containers"])
            expected_members = sorted([current_target["Id"], current_auditor["Id"]])
            if members != expected_members:
                raise RuntimeError("unexpected service attached to target network")
            if sorted(source_net["Containers"]) != sorted([source["Id"]]):
                raise RuntimeError("synthetic source isolation network changed")
            if target_net["Internal"] is not True or source_net["Internal"] is not True:
                raise RuntimeError("source/target Docker network is not internal")
            if any(
                value is not None
                for value in current_target["NetworkSettings"]["Ports"].values()
            ):
                raise RuntimeError("destination Mongo has a published port")
            if any(
                bindings
                for bindings in (current_target["HostConfig"].get("PortBindings") or {}).values()
            ):
                raise RuntimeError("destination Mongo has host port bindings")
            roles = set()
            for container_id in members:
                inspected = json.loads(
                    probe.docker(env, "inspect", container_id).stdout
                )[0]
                roles.add(inspected["Config"]["Labels"].get(f"{probe.LABEL}.role", ""))
            facts = {
                "target_id": current_target["Id"],
                "auditor_id": current_auditor["Id"],
                "target_ip": current_target["NetworkSettings"]["Networks"][target_network]["IPAddress"],
                "network_members": members,
                "network_roles": sorted(roles),
                "internal_network": target_net["Internal"],
                "source_id": source["Id"],
            }
            facts_path.write_text(json.dumps(facts), encoding="utf-8")
            os.chmod(facts_path, 0o644)
            return facts

        facts = docker_facts()
        operation = {
            "target_id": facts["target_id"], "source_id": facts["source_id"],
            "database": database, "backup": "synthetic-fixture-only",
            "backup_sha256": hashlib.sha256(project.encode()).hexdigest(),
        }

        def new_workspace(case_name):
            case_path = workspace / case_name
            case_path.mkdir(mode=0o777)
            os.chmod(case_path, 0o777)
            lock_path = case_path / "restore-operation.lock"
            config = {
                **operation, "lock_path": str(lock_path.resolve()),
                "evidence_path": str((case_path / "synthetic-restore-evidence.json").resolve()),
                "report_path": str((case_path / "validation-report.json").resolve()),
                "audit_path": str((case_path / "validation-audit.jsonl").resolve()),
            }
            operation_path.write_text(json.dumps(config), encoding="utf-8")
            os.chmod(operation_path, 0o644)
            Path(config["evidence_path"]).write_text(json.dumps({
                "status": "completed", "target_instance_id": config["target_id"],
                "database": database, "backup": config["backup"],
                "sha256": config["backup_sha256"], "restore_run_id": f"synthetic-{token}",
                "processing_enabled": False, "restore_lock_path": config["lock_path"],
                "evidence_origin": "synthetic-fixture-only",
            }), encoding="utf-8")
            os.chmod(config["evidence_path"], 0o644)
            journal_path = Path(config["evidence_path"]).with_suffix(
                Path(config["evidence_path"]).suffix + ".journal.jsonl"
            )
            journal = DurableJournal(journal_path)
            journal.append(
                f"synthetic-{token}", Phase.PREFLIGHT, "run_started",
                operation="isolated_restore",
            )
            journal.append(
                f"synthetic-{token}", Phase.PREFLIGHT, "restore_completed",
                target_instance_id=config["target_id"], database=database,
                backup=config["backup"], backup_sha256=config["backup_sha256"],
                evidence_origin="synthetic-fixture-only",
            )
            os.chmod(journal_path, 0o644)
            return config

        def invoke(config, action, *, uri=None, user=None, effective_database=None,
                   validation_id=None, confirmation=None):
            facts = docker_facts()
            child_env = {
                **os.environ,
                "PYTHONPATH": str(probe.REPO),
                "LAB_ACTION": action,
                "LAB_URI": uri or audit_uri,
                "LAB_USER": user or audit_user,
                "LAB_SOURCE_URI": source_uri,
                "LAB_EFFECTIVE_DATABASE": effective_database or database,
                "LAB_OPERATION_CONFIG": str(operation_path),
                "LAB_FACTS": str(facts_path),
                "LAB_NETNS": netns,
                "LAB_VALIDATION_ID": validation_id or "",
                "LAB_CONFIRMATION": confirmation or "",
            }
            child_env.pop("DOCKER_HOST", None)
            command = probe.isolated_auditor_command(
                process_pid, Path(__file__), "--auditor-child",
            )
            result = probe.run(command, env=child_env, timeout=90, check=False)
            if result.returncode:
                diagnostic = probe.sanitize(result.stderr or result.stdout, child_env)
                raise RuntimeError(
                    f"isolated validator child failed rc={result.returncode}: {diagnostic}"
                )
            return _validate_child_output(result.stdout)

        # Separate, explicit authorization probe; not part of validation monitor.
        positive_config = new_workspace("positive")
        write_probe = invoke(positive_config, "write-probe")
        assert write_probe["write_rejected"] is True and write_probe["error_code"] == 13
        evidence["auditor_identity"] = {
            "user": write_probe["user"],
            "role_actions": write_probe["privilege_actions"],
            "privilege_drop": {
                "uid": write_probe["uid"], "cap_eff": write_probe["cap_eff"],
                "no_new_privs": write_probe["no_new_privs"],
            },
            "docker_socket_access": write_probe["docker_socket_access"],
            "write_rejected": write_probe["write_rejected"],
            "write_rejection_code": write_probe["error_code"],
            "effective_endpoint": write_probe["effective_endpoint"],
        }
        evidence["ports_published"] = False
        evidence["isolation"] = {
            "target_network_internal": True,
            "source_network_internal": True,
            "source_operational": True,
            "source_unreachable_from_auditor": True,
        }

        positive = invoke(positive_config, "validate")
        evidence["positive_attempt"] = positive
        assert positive["accepted"] is True, positive
        assert positive["eligible_for_approval"] is True
        assert positive["result"] == "complete"
        assert positive["counts"]["documents"] == 7
        assert positive["counts"]["files"] == 6
        expected_chunk_count = sum(
            (len(row["payload"]) + 511) // 512
            for row in rows if row["kind"] != "completed-cleaned"
        )
        assert positive["counts"]["chunks"] == expected_chunk_count
        assert all(positive["indexes"].values())
        assert positive["legitimate_pending_counts"]["processing.expired_lease_recoverable"] == 1
        assert positive["legitimate_pending_counts"]["completed.original_cleaned"] == 1
        assert positive["processing_enabled"] is False
        assert positive["mongo_write_commands"] == []
        assert positive["inventory_before"] == positive["inventory_after"]
        assert positive["inventory_digest_before"] == positive["inventory_digest_after"]
        confirmation = (
            f"APPROVE {positive['instance_id']}/{positive['database']} "
            f"{positive['backup_sha256']} {positive['validation_id']}"
        )
        approval = invoke(
            positive_config, "approve",
            validation_id=positive["validation_id"], confirmation=confirmation,
        )
        assert approval["accepted"] is True
        assert approval["processing_enabled"] is False
        assert approval["mongo_write_commands"] == []
        assert approval["inventory_before"] == approval["inventory_after"]
        assert approval["inventory_digest_before"] == approval["inventory_digest_after"]
        evidence["positive"] = {
            "validation_eligible": True, "approval": approval["status"],
            "counts": positive["counts"], "indexes": positive["indexes"],
            "processing_enabled": False,
            "validation_writes": positive["mongo_write_commands"],
            "approval_writes": approval["mongo_write_commands"],
            "inventory_stable": True,
            "restore_run_id": positive["restore_run_id"],
            "synthetic_evidence": True,
        }

        def reset():
            probe.mongo_eval(env, target_name, _fixture_script(database, root_uri, rows))

        def negative_report(name, mutate, expected_code):
            reset()
            mutate()
            config = new_workspace(name)
            result = invoke(config, "validate")
            assert result["accepted"] is True, result
            assert result["eligible_for_approval"] is False, result
            assert expected_code in result["anomaly_counts"], result["anomaly_counts"]
            assert result["mongo_write_commands"] == []
            assert result["inventory_before"] == result["inventory_after"]
            assert result["inventory_digest_before"] == result["inventory_digest_after"]
            evidence["cases"][name] = {
                "rejected": True, "expected_anomaly": expected_code,
                "actual_anomalies": result["anomaly_counts"],
                "processing_enabled": result["processing_enabled"],
                "mongo_write_commands": result["mongo_write_commands"],
                "inventory_stable": True,
            }

        pending = rows[0]
        processing = rows[5]
        completed = rows[6]
        pending_file = str(pending["file_id"])
        processing_file = str(processing["file_id"])
        completed_doc = str(completed["doc_id"])

        negative_report(
            "missing-required-file",
            lambda: probe.mongo_eval(
                env, target_name,
                f"const c=new Mongo({_js(root_uri)});"
                f"c.getDB({_js(database)}).getCollection('fs.files').deleteOne({{_id:{_oid(pending['file_id'])}}});",
            ),
            "gridfs.file_missing",
        )
        negative_report(
            "missing-chunk",
            lambda: probe.mongo_eval(
                env, target_name,
                f"const c=new Mongo({_js(root_uri)});"
                f"c.getDB({_js(database)}).getCollection('fs.chunks').deleteOne({{files_id:{_oid(pending['file_id'])},n:1}});",
            ),
            "gridfs.chunk_count_mismatch",
        )
        negative_report(
            "completed-inconsistent-reference",
            lambda: probe.mongo_eval(
                env, target_name,
                f"const c=new Mongo({_js(root_uri)});"
                f"c.getDB({_js(database)}).processed_pdfs.updateOne({{_id:{_oid(completed['doc_id'])}}},"
                "{$set:{original_cleanup_status:null,original_deleted_at:null}});",
            ),
            "gridfs.file_missing",
        )
        negative_report(
            "incompatible-required-index",
            lambda: probe.mongo_eval(
                env, target_name,
                f"const c=new Mongo({_js(root_uri)});const d=c.getDB({_js(database)});"
                "d.processed_pdfs.dropIndex('pending_jobs_idx');"
                "d.processed_pdfs.createIndex({status:1},{name:'pending_jobs_idx'});",
            ),
            "index.missing_or_incompatible",
        )

        reset()
        inventory_config = new_workspace("inventory-change")
        inventory_report = invoke(inventory_config, "validate")
        assert inventory_report["eligible_for_approval"] is True
        probe.mongo_eval(
            env, target_name,
            f"const c=new Mongo({_js(root_uri)});"
            f"c.getDB({_js(database)}).processed_pdfs.updateOne({{_id:{_oid(pending['doc_id'])}}},"
            "{$set:{updated_at:new Date(Date.now()+5000)}});",
        )
        changed_approval = invoke(
            inventory_config, "approve",
            validation_id=inventory_report["validation_id"],
            confirmation=(
                f"APPROVE {inventory_report['instance_id']}/{inventory_report['database']} "
                f"{inventory_report['backup_sha256']} {inventory_report['validation_id']}"
            ),
        )
        assert changed_approval["accepted"] is False
        assert "changed" in changed_approval.get("message", "").lower() or (
            "validates" in changed_approval.get("message", "").lower()
        )
        assert changed_approval["mongo_write_commands"] == []
        evidence["cases"]["inventory-change-between-validate-approve"] = {
            "rejected": True, "message": changed_approval["message"],
            "processing_enabled": False, "mongo_write_commands": [],
        }

        reset()
        bad_credential_config = new_workspace("wrong-credential")
        bad_credential = invoke(
            bad_credential_config, "validate",
            uri=audit_uri.replace(audit_password, "incorrect-password"),
        )
        assert bad_credential["accepted"] is False
        evidence["cases"]["wrong-credential"] = {
            "rejected": True, "exception": bad_credential["exception"],
        }

        excessive_config = new_workspace("excessive-privilege")
        excessive = invoke(
            excessive_config, "validate", uri=writer_uri, user=writer_user,
        )
        assert excessive["accepted"] is False
        evidence["cases"]["excessive-privileges"] = {
            "rejected": True, "exception": excessive["exception"],
        }

        different_config = new_workspace("different-effective-database")
        different = invoke(
            different_config, "validate", uri=alt_uri, user=alternate_user,
            effective_database=alternate_database,
        )
        assert different["accepted"] is False
        evidence["cases"]["different-effective-destination"] = {
            "rejected": True, "exception": different["exception"],
            "effective_database": alternate_database,
            "authorized_database": database,
        }
        evidence["duration_seconds"] = round(time.monotonic() - started, 3)
        evidence["result"] = "passed"
    except BaseException as error:
        evidence["failure_type"] = type(error).__name__
        evidence["failure"] = probe.sanitize(str(error), env if "env" in locals() else None)
        raise
    finally:
        cleanup_errors = []
        tagged = probe.docker(
            env if "env" in locals() else {**os.environ, "DOCKER_HOST": probe.SOCKET},
            "ps", "-aq", "--filter", f"label={probe.LABEL}={project}", check=False,
        )
        if tagged.returncode:
            cleanup_errors.append("container-enumeration")
        for container_id in tagged.stdout.splitlines():
            cleanup_env = env if "env" in locals() else {**os.environ, "DOCKER_HOST": probe.SOCKET}
            probe.docker(cleanup_env, "rm", "-f", container_id, check=False)
            if probe.docker(cleanup_env, "inspect", container_id, check=False).returncode == 0:
                cleanup_errors.append(f"container-remains:{container_id}")
        for network in reversed(created_networks):
            cleanup_env = env if "env" in locals() else {**os.environ, "DOCKER_HOST": probe.SOCKET}
            probe.docker(cleanup_env, "network", "rm", network, check=False)
            if probe.docker(cleanup_env, "network", "inspect", network, check=False).returncode == 0:
                cleanup_errors.append(f"network-remains:{network}")
        for volume in reversed(created_volumes):
            cleanup_env = env if "env" in locals() else {**os.environ, "DOCKER_HOST": probe.SOCKET}
            probe.docker(cleanup_env, "volume", "rm", volume, check=False)
            if probe.docker(cleanup_env, "volume", "inspect", volume, check=False).returncode == 0:
                cleanup_errors.append(f"volume-remains:{volume}")
        evidence["cleanup"] = "complete" if not cleanup_errors else "failed"
        evidence["cleanup_errors"] = cleanup_errors
        evidence["duration_seconds"] = round(time.monotonic() - started, 3)
        evidence_path = Path("/var/tmp") / f"{project}-evidence.json"
        evidence_path.write_text(json.dumps(evidence, indent=2, sort_keys=True), encoding="utf-8")
        os.chmod(evidence_path, 0o600)
        print(f"RESTORE_VALIDATION_LAB_EVIDENCE={evidence_path}")
        if cleanup_errors:
            raise RuntimeError(f"exclusive lab cleanup unconfirmed: {cleanup_errors}")
        if workspace.exists():
            shutil.rmtree(workspace)
    if evidence["result"] != "passed":
        pytest.fail("restore validation integration lab failed; see sanitized evidence")


if __name__ == "__main__" and len(sys.argv) == 2 and sys.argv[1] == "--auditor-child":
    _child()
