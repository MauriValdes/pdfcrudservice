"""One-shot proof that the existing Motor environment works in an isolated netns.

Run from WSL Ubuntu-24.04 with the Stage 6 daemon. This probe creates only
randomly named, labelled MongoDB containers and internal networks; it does not
run any backup, verifier, or restore command.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
STARTER = Path("/var/tmp/pdfcrud-stage6-start.sh")
PYTHON = Path("/var/tmp/pdfcrud-stage6-test-env/bin/python")
SOCKET = "unix:///run/docker-stage6/docker.sock"
DATA_ROOT = "/var/lib/docker-stage6/data"
IMAGE = "mongo:8.0.38"
LABEL = "com.pdfcrud.restore-context"
SENSITIVE_VALUES = []


def sanitize(text, env=None):
    text = str(text or "")
    values = list(SENSITIVE_VALUES)
    if env:
        values.extend(
            value for key, value in env.items()
            if ("PASSWORD" in key or key.endswith("_URI")) and value
        )
    for value in sorted(set(values), key=len, reverse=True):
        text = text.replace(value, "[redacted]")
    text = re.sub(
        r"mongodb(?:\+srv)?://[^\s\"']+",
        "[redacted MongoDB URI]",
        text,
        flags=re.IGNORECASE,
    )
    if len(text) > 16000:
        text = (
            text[:8000] + "\n[diagnostic middle elided after sanitization]\n"
            + text[-8000:]
        )
    return text


def run(args, *, env=None, timeout=60, check=True):
    result = subprocess.run(
        args, env=env, cwd=REPO, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=timeout, check=False,
    )
    if check and result.returncode:
        diagnostic = sanitize(result.stderr or result.stdout, env)
        raise RuntimeError(
            f"{Path(args[0]).name} failed rc={result.returncode}: "
            f"{diagnostic}"
        )
    return result


def docker(env, *args, timeout=60, check=True):
    return run(["docker", *args], env=env, timeout=timeout, check=check)


def quoted(value):
    return json.dumps(value)


def mongo_eval(env, container, script):
    return docker(
        env, "exec", container, "mongosh", "--quiet", "--nodb", "--eval", script,
    )


def wait_mongo(env, container, username, password):
    js = (
        "try { let c=new Mongo("
        + quoted(f"mongodb://{username}:{password}@localhost:27017/admin?authSource=admin")
        + "); quit(c.getDB('admin').runCommand({ping:1}).ok===1?0:1); } "
        "catch (_) { quit(1); }"
    )
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        result = docker(
            env, "exec", container, "mongosh", "--quiet", "--nodb", "--eval", js,
            check=False, timeout=10,
        )
        if result.returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError(f"{container} readiness timed out")


def ensure_stage6_docker():
    """Reuse the approved launcher and assert the dedicated daemon resources."""
    if not STARTER.is_file() or not PYTHON.is_file() or not os.access(PYTHON, os.X_OK):
        raise RuntimeError("approved launcher or existing Python environment is unavailable")
    unit_active = run(
        ["systemctl", "is-active", "--quiet", "dockerd-stage6.service"],
        check=False, timeout=10,
    ).returncode == 0
    if not unit_active:
        containerd_active = run(
            ["systemctl", "is-active", "--quiet", "containerd-stage6.service"],
            check=False, timeout=10,
        ).returncode == 0
        if containerd_active:
            raise RuntimeError(
                "dockerd-stage6 is inactive while containerd-stage6 is active; "
                "approved launcher would collide with the existing unit"
            )
        run(["/bin/bash", str(STARTER)], timeout=120)
    env = {**os.environ, "DOCKER_HOST": SOCKET}
    root = docker(env, "info", "--format", "{{.DockerRootDir}}", timeout=20).stdout.strip()
    if root != DATA_ROOT:
        raise RuntimeError(f"unexpected Docker data root: {root!r}")
    docker(env, "image", "inspect", IMAGE, timeout=20)
    return env


def isolated_auditor_command(pid, script, *args):
    """Enter the auditor container's netns, then irrevocably drop host privileges."""
    nsenter = shutil.which("nsenter")
    setpriv = shutil.which("setpriv")
    if not nsenter or not setpriv:
        raise RuntimeError(
            f"required local isolation tools unavailable: nsenter={nsenter}, setpriv={setpriv}"
        )
    return [
        nsenter, "--target", str(pid), "--net", "--",
        setpriv, "--reuid=nobody", "--regid=nogroup", "--clear-groups",
        "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all",
        "--no-new-privs", str(PYTHON), str(Path(script).resolve()), *args,
    ]


def audit_process():
    """Run only after nsenter/setpriv; verify live auth, GridFS, write denial."""
    if os.geteuid() == 0:
        raise RuntimeError("auditor process retained uid 0")
    status_lines = Path("/proc/self/status").read_text().splitlines()
    cap_eff = next(row.split()[1] for row in status_lines if row.startswith("CapEff:"))
    no_new_privs = next(row.split()[1] for row in status_lines if row.startswith("NoNewPrivs:"))
    if int(cap_eff, 16) != 0 or no_new_privs != "1":
        raise RuntimeError("auditor has capabilities or can gain privileges")
    docker_socket = Path("/run/docker-stage6/docker.sock")
    if docker_socket.exists() and os.access(docker_socket, os.R_OK | os.W_OK):
        raise RuntimeError("auditor can access the Docker socket")
    if os.environ.get("DOCKER_HOST"):
        raise RuntimeError("DOCKER_HOST leaked into auditor")
    expected_netns = os.environ["EXPECTED_NETNS"]
    actual_netns = os.readlink("/proc/self/ns/net")
    if actual_netns != expected_netns:
        raise RuntimeError("auditor did not enter the designated network namespace")

    from motor.motor_asyncio import AsyncIOMotorClient
    from pymongo.errors import OperationFailure, ServerSelectionTimeoutError
    from src.repository.gridfs_repository import GridFSRepository

    async def check():
        target_uri = os.environ["AUDIT_URI"]
        database_name = os.environ["AUDIT_DATABASE"]
        client = AsyncIOMotorClient(target_uri, serverSelectionTimeoutMS=2500)
        try:
            db = client[database_name]
            await db.command("ping")
            status = await db.command("connectionStatus", showPrivileges=True)
            auth = status["authInfo"]
            expected_user = os.environ["AUDIT_USER"]
            if not any(
                user["user"] == expected_user and user["db"] == database_name
                for user in auth["authenticatedUsers"]
            ):
                raise RuntimeError("unexpected authenticated MongoDB identity")
            privileges = auth["authenticatedUserPrivileges"]
            actions = {action for privilege in privileges for action in privilege["actions"]}
            forbidden = {
                "insert", "update", "remove", "createIndex", "dropIndex",
                "createCollection", "dropCollection", "dropDatabase", "createUser",
                "updateUser", "grantRole", "revokeRole", "shutdown",
            }
            if not privileges or actions & forbidden:
                raise RuntimeError("auditor privileges include write/admin actions")

            file_id = json.loads(os.environ["GRIDFS_FILE_ID"], object_hook=lambda x: x)
            from bson import ObjectId
            file_id = ObjectId(file_id)
            repository = GridFSRepository(db)
            chunks = []
            async for block in repository.iter_read_chunks(file_id, block_size=4096):
                chunks.append(block)
            content = b"".join(chunks)
            expected_sha = os.environ["GRIDFS_SHA256"]
            if not content or hashlib.sha256(content).hexdigest() != expected_sha:
                raise RuntimeError("GridFSRepository content/hash mismatch")

            write_denied = False
            try:
                await db["processed_pdfs"].insert_one({"_id": "readonly-probe"})
            except OperationFailure as error:
                write_denied = error.code == 13
                if not write_denied:
                    raise
            if not write_denied:
                raise RuntimeError("auditor write was not rejected with Unauthorized")

            source_uri = os.environ["SOURCE_PROBE_URI"]
            source_unreachable = False
            source_client = AsyncIOMotorClient(
                source_uri, serverSelectionTimeoutMS=1200, connectTimeoutMS=800,
            )
            try:
                await source_client.admin.command("ping")
            except ServerSelectionTimeoutError:
                source_unreachable = True
            finally:
                source_client.close()
            if not source_unreachable:
                raise RuntimeError("synthetic source was reachable from auditor netns")
            return {
                "authenticated_user": expected_user,
                "database": database_name,
                "privilege_actions": sorted(actions),
                "gridfs_bytes": len(content),
                "gridfs_sha256": hashlib.sha256(content).hexdigest(),
                "write_rejected": write_denied,
                "source_unreachable": source_unreachable,
                "effective_endpoint": client.address,
                "uid": os.geteuid(),
                "cap_eff": cap_eff,
                "no_new_privs": no_new_privs,
                "docker_socket_access": False,
            }
        finally:
            client.close()

    print("AUDITOR_RESULT=" + json.dumps(asyncio.run(check()), sort_keys=True))


def main():
    if len(sys.argv) == 2 and sys.argv[1] == "--audit":
        audit_process()
        return
    if sys.platform != "linux" or not Path("/proc").exists():
        raise RuntimeError("probe must run inside WSL/Linux")
    env = ensure_stage6_docker()

    token = secrets.token_hex(6)
    project = f"pdfcrud-restore-context-{token}"
    db_name = f"restore_context_{token}"
    source_net, target_net = f"{project}-source-net", f"{project}-target-net"
    source_name, target_name, auditor_name = (
        f"{project}-source", f"{project}-target", f"{project}-auditor-netns",
    )
    root_user, audit_user = f"bootstrap_{token}", f"auditor_{token}"
    root_password, audit_password = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    SENSITIVE_VALUES.extend((root_password, audit_password))
    created_networks, created_containers = [], []
    evidence = {
        "project": project, "image": IMAGE, "data_root": root,
        "mechanism": "nsenter network namespace + setpriv drop uid/capabilities",
        "result": "failed", "cleanup": "pending",
    }
    for args in (
        ("ps", "-aq", "--filter", f"label={LABEL}={project}"),
        ("network", "ls", "-q", "--filter", f"label={LABEL}={project}"),
    ):
        if docker(env, *args).stdout.strip():
            raise RuntimeError("randomized disposable resource name/label collision")
    try:
        for network in (source_net, target_net):
            docker(
                env, "network", "create", "--internal", "--label",
                f"{LABEL}={project}", network,
            )
            created_networks.append(network)
        for name, network in ((source_name, source_net), (target_name, target_net)):
            docker(
                env, "run", "--pull=never", "-d", "--name", name, "--network", network,
                "--label", f"{LABEL}={project}", "--tmpfs", "/data/db:rw,size=256m",
                "-e", f"MONGO_INITDB_ROOT_USERNAME={root_user}",
                "-e", f"MONGO_INITDB_ROOT_PASSWORD={root_password}",
                IMAGE, "--auth",
            )
            created_containers.append(name)
            wait_mongo(env, name, root_user, root_password)

        source = json.loads(docker(env, "inspect", source_name).stdout)[0]
        target = json.loads(docker(env, "inspect", target_name).stdout)[0]
        for inspect in (source, target):
            if inspect["NetworkSettings"]["Ports"]["27017/tcp"] is not None:
                raise RuntimeError("Mongo container unexpectedly publishes a port")
        source_ip = source["NetworkSettings"]["Networks"][source_net]["IPAddress"]
        target_ip = target["NetworkSettings"]["Networks"][target_net]["IPAddress"]
        if not source_ip or not target_ip:
            raise RuntimeError("Docker did not assign isolated network addresses")

        # Prove the source is live from its own namespace before testing denial.
        source_ping = (
            "const c=new Mongo("
            + quoted(f"mongodb://{root_user}:{root_password}@localhost:27017/admin?authSource=admin")
            + "); if(c.getDB('admin').runCommand({ping:1}).ok!==1) quit(1);"
        )
        mongo_eval(env, source_name, source_ping)

        payload = (b"%PDF-1.7 disposable namespace probe\n" * 2000)
        file_id = secrets.token_hex(12)
        file_id_js = f"ObjectId('{file_id}')"
        checksum = hashlib.sha256(payload).hexdigest()
        # Seed one real GridFS file (two chunks) and the read-only identity.
        chunks = [payload[:len(payload)//2], payload[len(payload)//2:]]
        chunk_literals = [
            f"BinData(0,'{__import__('base64').b64encode(block).decode()}')"
            for block in chunks
        ]
        target_root_uri = (
            f"mongodb://{root_user}:{root_password}@localhost:27017/admin?authSource=admin"
        )
        setup_script = f"""
const c=new Mongo({quoted(target_root_uri)});
const d=c.getDB({quoted(db_name)});
const roleResult=d.runCommand({{createRole:"context_auditor",roles:[],privileges:[
  {{resource:{{db:{quoted(db_name)},collection:""}},actions:["listCollections"]}},
  ...["processed_pdfs","fs.files","fs.chunks"].map(collection =>
    ({{resource:{{db:{quoted(db_name)},collection}},actions:["find","listIndexes"]}}))
]}});
if(roleResult.ok!==1) throw new Error("audit role bootstrap failed: "+JSON.stringify(roleResult));
const userResult=d.runCommand({{createUser:{quoted(audit_user)},pwd:{quoted(audit_password)},
  roles:[{{role:"context_auditor",db:{quoted(db_name)}}}]}});
if(userResult.ok!==1) throw new Error("audit user bootstrap failed: "+JSON.stringify(userResult));
const fid={file_id_js}; const now=new Date();
d.getCollection("fs.files").insertOne({{_id:fid,filename:"probe.pdf",
  length:{len(payload)},chunkSize:{len(chunks[0])},uploadDate:now,
  metadata:{{checksum:{quoted(checksum)}}}}});
d.getCollection("fs.chunks").insertMany([
  {{_id:ObjectId(),files_id:fid,n:0,data:{chunk_literals[0]}}},
  {{_id:ObjectId(),files_id:fid,n:1,data:{chunk_literals[1]}}}
]);
d.processed_pdfs.insertOne({{_id:ObjectId(),filename:"probe.pdf",status:"pending",
  checksum:{quoted(checksum)},size_bytes:{len(payload)},file_id:fid,
  created_at:now,updated_at:now,attempt_count:0}});
print("FIXTURE_OK");
"""
        mongo_eval(env, target_name, setup_script)

        docker(
            env, "run", "--pull=never", "-d", "--name", auditor_name, "--network", target_net,
            "--entrypoint", "sleep",
            "--label", f"{LABEL}={project}", IMAGE, "infinity",
        )
        created_containers.append(auditor_name)
        auditor = json.loads(docker(env, "inspect", auditor_name).stdout)[0]
        pid = int(auditor["State"]["Pid"])
        namespace = os.readlink(f"/proc/{pid}/ns/net")
        target_net_inspect = json.loads(docker(env, "network", "inspect", target_net).stdout)[0]
        if target_net_inspect["Internal"] is not True:
            raise RuntimeError("destination network is not internal")
        if set(target_net_inspect["Containers"]) != {target["Id"], auditor["Id"]}:
            raise RuntimeError("unexpected container attached to destination network")
        if set(json.loads(docker(env, "network", "inspect", source_net).stdout)[0]["Containers"]) != {source["Id"]}:
            raise RuntimeError("unexpected container attached to synthetic source network")

        audit_uri = (
            f"mongodb://{audit_user}:{audit_password}@{target_ip}:27017/{db_name}"
            f"?authSource={db_name}&directConnection=true"
        )
        source_uri = (
            f"mongodb://{root_user}:{root_password}@{source_ip}:27017/admin"
            "?authSource=admin&directConnection=true"
        )
        audit_env = {
            **env, "PYTHONPATH": str(REPO), "AUDIT_URI": audit_uri,
            "AUDIT_DATABASE": db_name, "AUDIT_USER": audit_user,
            "GRIDFS_FILE_ID": json.dumps(file_id),
            "GRIDFS_SHA256": checksum, "SOURCE_PROBE_URI": source_uri,
            "EXPECTED_NETNS": namespace,
        }
        # The child receives no Docker endpoint and runs as nobody with an
        # empty capability bounding set and no-new-privileges.
        audit_env.pop("DOCKER_HOST", None)
        command = [
        *isolated_auditor_command(pid, Path(__file__), "--audit"),
    ]
        result = run(command, env=audit_env, timeout=30, check=False)
        if result.returncode:
            raise RuntimeError(
                f"isolated auditor failed rc={result.returncode}: "
                f"{sanitize(result.stderr or result.stdout, audit_env)}"
            )
        result_line = next(
            (line[len("AUDITOR_RESULT="):] for line in result.stdout.splitlines()
             if line.startswith("AUDITOR_RESULT=")),
            None,
        )
        if not result_line:
            raise RuntimeError("auditor emitted no sanitized result")
        audit_result = json.loads(result_line)
        evidence["auditor"] = audit_result
        effective_endpoint = audit_result["effective_endpoint"]
        if isinstance(effective_endpoint, list):
            effective_endpoint = tuple(effective_endpoint)
        if effective_endpoint not in {(target_ip, 27017), target_ip}:
            raise RuntimeError("Motor selected an unexpected destination endpoint")
        evidence.update({
            "auditor": audit_result,
            "target_container_id": target["Id"],
            "source_container_id": source["Id"],
            "target_network": target_net,
            "source_network": source_net,
            "ports_published": False,
            "result": "passed",
        })
    finally:
        active_error = sys.exc_info()[1]
        if active_error is not None:
            evidence["failure_type"] = type(active_error).__name__
            evidence["failure"] = sanitize(str(active_error), env)
        errors = []
        tagged_containers = docker(
            env, "ps", "-aq", "--filter", f"label={LABEL}={project}", check=False,
        )
        if tagged_containers.returncode:
            errors.append("container-enumeration-failed")
        for container_id in tagged_containers.stdout.splitlines():
            docker(env, "rm", "-f", container_id, check=False)
            if docker(env, "inspect", container_id, check=False).returncode == 0:
                errors.append(f"container-remains:{container_id}")
        remaining = docker(
            env, "ps", "-aq", "--filter", f"label={LABEL}={project}", check=False,
        )
        if remaining.returncode or remaining.stdout.strip():
            errors.append("containers-remain")
        for name in reversed(created_networks):
            docker(env, "network", "rm", name, check=False)
            if docker(env, "network", "inspect", name, check=False).returncode == 0:
                errors.append(f"network-remains:{name}")
        evidence["cleanup"] = "complete" if not errors else "failed"
        evidence["cleanup_errors"] = errors
        evidence_path = Path("/var/tmp") / f"{project}-evidence.json"
        evidence_path.write_text(json.dumps(evidence, indent=2, sort_keys=True), encoding="utf-8")
        os.chmod(evidence_path, 0o600)
        print(f"CONTEXT_PROBE_EVIDENCE={evidence_path}")
        if errors:
            raise RuntimeError(f"exclusive resource cleanup unconfirmed: {errors}")
    if evidence["result"] != "passed":
        raise RuntimeError("auditor context probe did not pass; see sanitized evidence")
    print("CONTEXT_PROBE_RESULT=passed")


if __name__ == "__main__":
    main()
