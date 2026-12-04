"""Single opt-in end-to-end restore rehearsal on the dedicated WSL daemon."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import subprocess
import time
from dataclasses import replace
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

import pytest

from src.maintenance.backup_dump import (
    AtomicBackupPublisher,
    DockerExecMongoDumpRunner,
    DumpRequest,
    TemporaryMongoDump,
    _sanitize_diagnostic,
)
from src.maintenance.backup_restore import (
    IsolatedBackupRestore,
    RestoreError,
    RestoreTarget,
    SubprocessMongoRestoreRunner,
)
from src.maintenance.offline_maintenance import DurableJournal

pytestmark = [pytest.mark.integration, pytest.mark.docker_lab]

IMAGE = "mongo:8.0.38"
TOOLS_VERSION = "100.20.1"
SOURCE_DATABASE = "processed_pdfs"
RESTORE_DATABASE = "stage6_restore"
COLLECTIONS = ("processed_pdfs", "fs.files", "fs.chunks")
DOCKER_HOST_REQUIRED = "unix:///run/docker-stage6/docker.sock"
LAB_LABEL = "com.pdfcrud.restore-lab"


def _run(args, *, timeout=30, env=None, check=True):
    result = subprocess.run(
        ["docker", *args], env=env or os.environ.copy(), capture_output=True,
        text=True, encoding="utf-8", errors="replace", timeout=timeout, check=False,
    )
    if check and result.returncode:
        raise RuntimeError(
            f"docker command failed with status {result.returncode}: "
            f"{(result.stderr or '')[-500:]}"
        )
    return result


def _inspect_ready_container(name: str, env, timeout: float = 30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        container = json.loads(_run(["inspect", name], env=env).stdout)[0]
        if container.get("State", {}).get("Running") is True:
            return container
        if container.get("State", {}).get("Status") in {"exited", "dead"}:
            raise RuntimeError("disposable MongoDB container exited before readiness")
        time.sleep(0.25)
    raise RuntimeError("disposable MongoDB container did not become ready")


def _write_private(path: Path, payload: dict):
    temporary = path.with_name(path.name + ".tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        json.dump(payload, stream, sort_keys=True, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _counts(database):
    return {name: database[name].count_documents({}) for name in COLLECTIONS}


def _write_tools_wrapper(
    path: Path, *, target_network: str, project: str, runner_name: str,
):
    """Run mongorestore in a tracked disposable client on the target network."""
    path.write_text(
        f"""#!/usr/bin/env bash
set -uo pipefail
if [[ "${{1:-}}" == "--version" ]]; then
  exec docker run --pull=never --rm --network {target_network} mongo:8.0.38 mongorestore --version
fi
config=""
archive=""
args=()
while (($#)); do
  case "$1" in
    --config)
      config="$2"; args+=(--config /lab/restore-config.yaml); shift 2 ;;
    --archive)
      archive="$2"; args+=(--archive=/lab/restore.archive); shift 2 ;;
    --archive=*)
      archive="${{1#--archive=}}"; args+=(--archive=/lab/restore.archive); shift ;;
    *)
      args+=("$1"); shift ;;
  esac
done
[[ -n "$config" && -n "$archive" ]]
archive_stage_dir=$(mktemp -d /var/tmp/pdfcrud-restore-archive.XXXXXXXX) || exit 125
chmod 0700 "$archive_stage_dir"
archive_mount="$archive_stage_dir/restore.archive"
cleanup_archive() {{
  rm -f -- "$archive_mount" || return 1
  if [[ -d "$archive_stage_dir" ]]; then
    rmdir -- "$archive_stage_dir" 2>/dev/null || return 1
  fi
}}
trap cleanup_archive EXIT
if ! cp -- "$archive" "$archive_mount" \
    || ! chown 999:999 "$archive_mount" \
    || ! chmod 0400 "$archive_mount"; then
  exit 125
fi
runner_id=$(docker create --name {runner_name} \\
  --label {LAB_LABEL}={project} --label {LAB_LABEL}.role=restore-runner \\
  --network {target_network} \\
  --mount "type=bind,src=$config,dst=/lab/restore-config.yaml,readonly" \\
  --mount "type=bind,src=$archive_mount,dst=/lab/restore.archive,readonly" \\
  mongo:8.0.38 mongorestore "${{args[@]}}") || exit 125
cleanup() {{
  docker rm -f "$runner_id" >/dev/null 2>&1 || true
  cleanup_archive || return 1
  if docker inspect "$runner_id" >/dev/null 2>&1; then
    echo RESTORE_RUNNER_CLEANUP=unconfirmed >&2
    return 1
  fi
  echo RESTORE_RUNNER_CLEANUP=confirmed >&2
}}
trap cleanup EXIT
docker start -a "$runner_id"
status=$?
running=$(docker inspect --format '{{{{.State.Running}}}}' "$runner_id" 2>/dev/null || echo unknown)
  if [[ "$running" != "false" ]]; then
    docker rm -f "$runner_id" >/dev/null 2>&1 || true
    cleanup_archive || exit 125
    if docker inspect "$runner_id" >/dev/null 2>&1; then
    echo RESTORE_RUNNER_CLEANUP=unconfirmed >&2
    exit 125
  fi
  echo RESTORE_RUNNER_CLEANUP=confirmed >&2
  trap - EXIT
  exit "$status"
fi
docker rm "$runner_id" >/dev/null || exit 125
cleanup_archive || exit 125
if docker inspect "$runner_id" >/dev/null 2>&1; then
  echo RESTORE_RUNNER_CLEANUP=unconfirmed >&2
  exit 125
fi
echo RESTORE_RUNNER_CLEANUP=confirmed >&2
trap - EXIT
exit "$status"
""",
        encoding="utf-8",
    )
    path.chmod(0o700)


def _run_mongosh_client(*, env, network: str, project: str, state_dir: Path,
                        script: str, name_prefix: str, timeout: int = 30):
    """Run and forcibly reap a read-only-mounted Mongo shell client."""
    __tracebackhide__ = True
    token = secrets.token_hex(5)
    script_path = state_dir / f"{name_prefix}-{token}.js"
    descriptor = os.open(
        # The containing state directory is owner-only (0700); make the
        # read-only bind mount readable by the image's non-root mongosh user.
        script_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644,
    )
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(script)
        stream.flush()
        os.fsync(stream.fileno())
    container_name = f"{project}-{name_prefix}-{token}"
    container_id = None
    try:
        created = _run([
            "create", "--name", container_name,
            "--label", f"{LAB_LABEL}={project}",
            "--label", f"{LAB_LABEL}.role=mongo-client",
            "--network", network,
            "--mount", f"type=bind,src={script_path},dst=/lab/script.js,readonly",
            IMAGE, "mongosh", "--quiet", "--nodb", "--file", "/lab/script.js",
        ], env=env, timeout=timeout)
        container_id = created.stdout.strip()
        result = _run(["start", "-a", container_id], env=env,
                      timeout=timeout, check=False)
        if result.returncode:
            diagnostic = re.sub(
                r"mongodb(?:\+srv)?://[^\s\"']+", "[redacted MongoDB URI]",
                (result.stderr or "")[-500:],
            )
            raise RuntimeError(f"isolated mongosh client failed: {diagnostic}")
        return result.stdout
    finally:
        if container_id:
            _run(["rm", "-f", container_id], env=env, check=False)
            inspected = _run(["inspect", container_id], env=env, check=False)
            if inspected.returncode == 0:
                raise RuntimeError("temporary Mongo client termination is unconfirmed")
        script_path.unlink(missing_ok=True)


def _wait_for_mongo(container_id: str, env, timeout: float = 90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = _run([
            "exec", container_id, "mongosh", "--quiet", "--nodb", "--eval",
            "try { const c=new Mongo('mongodb://localhost:27017'); "
            "quit(c.getDB('admin').runCommand({ping:1}).ok ? 0 : 1); } "
            "catch (_) { quit(1); }",
        ], env=env, check=False, timeout=5)
        if result.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError("disposable MongoDB did not become ready")


def _wait_for_mongo_on_network(
    container_name: str,
    *,
    network: str,
    project: str,
    state_dir: Path,
    env,
    timeout: float = 90,
):
    """Wait until MongoDB accepts connections from its isolated client network."""
    deadline = time.monotonic() + timeout
    script = (
        f"const c=new Mongo('mongodb://{container_name}:27017'); "
        "if(c.getDB('admin').runCommand({ping:1}).ok!==1) quit(1); "
        "print('MONGO_NETWORK_READY');"
    )
    while time.monotonic() < deadline:
        try:
            output = _run_mongosh_client(
                env=env,
                network=network,
                project=project,
                state_dir=state_dir,
                script=script,
                name_prefix="mongo-network-ready",
                timeout=10,
            )
            if "MONGO_NETWORK_READY" in output:
                return
        except RuntimeError:
            pass
        time.sleep(1)
    raise RuntimeError("disposable MongoDB is not reachable from its isolated network")


class _LabWindow:
    """A small local gate for the synthetic-only, network-isolated source."""
    def __init__(self, journal: DurableJournal):
        self.journal = journal
        self.run_id = "restore-lab-run"
        self.remaining_seconds = 600
        self._lock = asyncio.Lock()

    def serialize_actions(self):
        return self._lock

    async def assert_active(self):
        return None

    async def revoke(self, _reason):
        return None


class _LabArchiveVerifier:
    def __init__(self, restore_uri: str, target_database: str, executable: str):
        self.restore_uri = restore_uri
        self.target_database = target_database
        self.executable = executable
        self.last_result = None

    def _sanitize_output(self, output):
        if isinstance(output, str):
            output = output.encode("utf-8", errors="replace")
        text = _sanitize_diagnostic(output or b"", self.restore_uri)
        parsed = urlsplit(self.restore_uri)
        for credential in (parsed.username, parsed.password):
            if credential:
                for value in {credential, quote(unquote(credential), safe="")}:
                    text = text.replace(value, "[redacted credential]")
        return text

    def verify(self, archive: Path):
        __tracebackhide__ = True
        import tempfile

        private_directory = Path(tempfile.mkdtemp(prefix="pdf-restore-dryrun-"))
        if os.name == "posix":
            private_directory.chmod(0o700)
        config_path = private_directory / "restore.yaml"
        descriptor = os.open(
            config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o644 if os.name == "posix" else 0o600,
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as config:
                config.write("uri: " + json.dumps(self.restore_uri) + "\n")
                config.flush()
                os.fsync(config.fileno())
            command = [
                self.executable, "--config", str(config_path), f"--archive={archive}",
                "--dryRun", "--stopOnError",
            ]
            for name in COLLECTIONS:
                command.extend(["--nsInclude", f"{SOURCE_DATABASE}.{name}"])
            command.extend([
                "--nsFrom", f"{SOURCE_DATABASE}.*",
                "--nsTo", f"{self.target_database}.*",
            ])
            result = subprocess.run(
                command, capture_output=True, timeout=45, check=False,
            )
            self.last_result = {
                "command": command,
                "returncode": result.returncode,
                "stdout": self._sanitize_output(result.stdout),
                "stderr": self._sanitize_output(result.stderr),
            }
            self.last_diagnostic = self.last_result["stderr"]
            return result.returncode == 0
        finally:
            config_path.unlink(missing_ok=True)
            private_directory.rmdir()


class _RealRestorePreflight:
    def __init__(self, *, env, source_container, target_container, target_network,
                 source_network, target_volume, target_name, source_name,
                 target_uri, restore_user, project, state_dir):
        self.env = env
        self.source_container = source_container
        self.target_container = target_container
        self.target_network = target_network
        self.source_network = source_network
        self.target_volume = target_volume
        self.target_name = target_name
        self.source_name = source_name
        self.target_uri = target_uri
        self.restore_user = restore_user
        self.project = project
        self.state_dir = state_dir

    def _inspect(self, name):
        return json.loads(_run(["inspect", name], env=self.env).stdout)[0]

    def inspect(self, target):
        __tracebackhide__ = True
        from urllib.parse import urlsplit

        parsed = urlsplit(target.uri)
        expected = urlsplit(self.target_uri)
        assert (parsed.hostname, parsed.port, parsed.username) == (
            self.target_name, 27017, self.restore_user,
        )
        assert (expected.hostname, expected.port) == (self.target_name, 27017)
        container = self._inspect(self.target_container)
        source = self._inspect(self.source_container)
        actual_instance_id = container["Id"]
        assert actual_instance_id == self.target_container == target.instance_id
        assert container["State"]["Running"] is True
        assert source["State"]["Running"] is True
        assert container["Config"]["Image"] == IMAGE
        assert not any(
            binding for binding in
            (container.get("HostConfig", {}).get("PortBindings") or {}).values()
            if binding
        )
        assert all(
            binding is None for binding in
            (container.get("NetworkSettings", {}).get("Ports") or {}).values()
        )
        mounts = [
            (mount["Name"], mount["Destination"])
            for mount in container["Mounts"]
            if mount["Destination"] == "/data/db"
        ]
        assert mounts == [(self.target_volume, "/data/db")]
        network = json.loads(
            _run(["network", "inspect", self.target_network], env=self.env).stdout
        )[0]
        source_network = json.loads(
            _run(["network", "inspect", self.source_network], env=self.env).stdout
        )[0]
        assert network["Internal"] is True and source_network["Internal"] is True
        assert network["Labels"].get(LAB_LABEL) == self.project
        assert source_network["Labels"].get(LAB_LABEL) == self.project
        assert set(network["Containers"]) == {self.target_container}
        assert set(source_network["Containers"]) == {self.source_container}
        assert self.target_network != self.source_network
        volume = json.loads(
            _run(["volume", "inspect", self.target_volume], env=self.env).stdout
        )[0]
        assert volume["Labels"].get(LAB_LABEL) == self.project
        project_containers = _run([
            "ps", "-aq", "--no-trunc", "--filter", f"label={LAB_LABEL}={self.project}",
        ], env=self.env).stdout.splitlines()
        assert set(project_containers) == {self.source_container, self.target_container}
        target_ip = container["NetworkSettings"]["Networks"][self.target_network]["IPAddress"]
        source_ip = source["NetworkSettings"]["Networks"][self.source_network]["IPAddress"]
        assert target_ip and source_ip
        script = f"""
const uri = {json.dumps(target.uri)};
const sourceUri = {json.dumps(f"mongodb://{source_ip}:27017/?directConnection=true&serverSelectionTimeoutMS=1500")};
const expectedDb = {json.dumps(RESTORE_DATABASE)};
const expectedUser = {json.dumps(self.restore_user)};
const expectedCollections = {json.dumps(list(COLLECTIONS))};
try {{
  const client = new Mongo(uri);
  const auth = client.getDB("admin").runCommand({{connectionStatus: 1, showPrivileges: true}}).authInfo;
  const database = client.getDB(expectedDb);
  const roles = auth.authenticatedUserRoles || [];
  const users = auth.authenticatedUsers || [];
  const privileges = auth.authenticatedUserPrivileges || [];
  const required = [
    ["", ["listCollections"]],
    ...expectedCollections.map((name) => [name, ["insert", "createIndex", "createCollection", "dropCollection"]]),
  ];
  const grantsOk = required.every(([collection, actions]) => {{
    const grant = privileges.find((item) => item.resource?.db === expectedDb
      && item.resource?.collection === collection);
    return grant && actions.every((action) => grant.actions.includes(action));
  }});
  const forbidden = privileges.some((item) =>
    item.actions.some((action) => ["dropDatabase", "find", "update", "remove", "grantRole", "createUser"].includes(action)));
  const collections = database.getCollectionNames();
  let sourceReachable = false;
  try {{
    const source = new Mongo(sourceUri);
    source.getDB("admin").runCommand({{ping: 1}});
    sourceReachable = true;
  }} catch (error) {{
    sourceReachable = !/ServerSelection|Network|Socket/.test(String(error?.name));
  }}
  print("LAB_RESULT:" + JSON.stringify({{
    ok: users.length === 1 && users[0].user === expectedUser
      && users[0].db === expectedDb && roles.length === 1
      && roles[0].role === "pdfinfra_restore_v1" && roles[0].db === expectedDb
      && grantsOk && !forbidden && collections.length === 0,
    user: users[0]?.user, roles, grantsOk, forbidden,
    empty: collections.length === 0, sourceReachable
  }}));
}} catch (error) {{
  print("LAB_RESULT:" + JSON.stringify({{ok: false, errorName: String(error?.name)}}));
}}
"""
        output = _run_mongosh_client(
            env=self.env, network=self.target_network, project=self.project,
            state_dir=self.state_dir, script=script, name_prefix="preflight",
            timeout=15,
        )
        result_line = next(
            line[len("LAB_RESULT:"):]
            for line in output.splitlines() if line.startswith("LAB_RESULT:")
        )
        details = json.loads(result_line)
        assert details.get("ok") is True, "authenticated target/role preflight failed"
        assert details.get("sourceReachable") is False, (
            "target-network client reached the source MongoDB"
        )
        version_output = _run(
            ["exec", self.target_container, "mongod", "--version"],
            env=self.env, timeout=10,
        ).stdout
        version_match = re.search(r"db version v([0-9.]+)", version_output)
        assert version_match, "target MongoDB version could not be verified"
        return {
            "instance_id": actual_instance_id,
            "database": target.database,
            "empty": details["empty"],
            "api_active": False,
            "worker_active": False,
            "maintenance_active": False,
            "source_reachable": details["sourceReachable"],
            "credential_valid": True,
            "restore_role_minimal": details["grantsOk"] and not details["forbidden"],
            "endpoint": f"{self.target_name}:27017",
            "authenticated_user": self.restore_user,
            "mongo_version": version_match.group(1),
        }


@pytest.mark.docker_lab
def test_real_isolated_restore_into_two_disposable_mongo_instances(tmp_path):
    __tracebackhide__ = True
    if os.environ.get("PDF_BACKUP_RESTORE_DOCKER_LAB") != "1":
        pytest.skip("set PDF_BACKUP_RESTORE_DOCKER_LAB=1 for the one-shot restore lab")
    if os.environ.get("DOCKER_HOST") != DOCKER_HOST_REQUIRED:
        pytest.fail("restore lab requires the dedicated stage6 Docker daemon")
    engine = _run(["info", "--format", "{{.DockerRootDir}}"])
    assert engine.stdout.strip() == "/var/lib/docker-stage6/data"

    project = f"pdfcrud-restore-{os.getpid()}-{secrets.token_hex(5)}".lower()
    source_name, target_name = f"{project}-source", f"{project}-target"
    source_net, target_net = f"{project}-source-net", f"{project}-target-net"
    source_volume, target_volume = f"{project}-source-data", f"{project}-target-data"
    root_user = "stage6_bootstrap"
    backup_user = "pdf_mongo_backup"
    restore_user = "pdf_mongo_restore"
    root_password = secrets.token_urlsafe(32)
    backup_password = secrets.token_urlsafe(32)
    restore_password = secrets.token_urlsafe(32)
    audit_password = secrets.token_urlsafe(32)
    temp_root = Path("/var/tmp") / project
    evidence_path = Path("/var/tmp") / f"{project}-evidence.json"
    evidence = {
        "project": project,
        "image": IMAGE,
        "expected_tools_version": TOOLS_VERSION,
        "phase": "initialization",
        "checks": {},
        "cleanup": "pending",
        "result": "running",
    }
    env = {**os.environ, "DOCKER_HOST": DOCKER_HOST_REQUIRED}
    created_networks = []
    created_volumes = []
    created_containers = []
    root_env_file = None
    try:
        temp_root.mkdir(mode=0o700)
        if os.name != "nt":
            temp_root.chmod(0o700)
        for name in ("archives", "published", "state"):
            directory = temp_root / name
            directory.mkdir(mode=0o700)
            if os.name != "nt":
                directory.chmod(0o700)
        tools_wrapper = temp_root / "mongorestore"
        _write_tools_wrapper(
            tools_wrapper, target_network=target_net, project=project,
            runner_name=f"{project}-restore-runner",
        )

        for network in (source_net, target_net):
            _run([
                "network", "create", "--internal",
                "--label", f"{LAB_LABEL}={project}", network,
            ], env=env)
            created_networks.append(network)
        for volume in (source_volume, target_volume):
            _run([
                "volume", "create", "--label", f"{LAB_LABEL}={project}", volume,
            ], env=env)
            created_volumes.append(volume)
        evidence["phase"] = "verify_tools"
        tools = _run([
            "run", "--pull=never", "--rm", "--network", target_net,
            IMAGE, "mongorestore", "--version",
        ], env=env, timeout=45)
        match = re.search(r"mongorestore version:\s*([0-9.]+)", tools.stdout)
        assert tools.returncode == 0 and match and match.group(1) == TOOLS_VERSION
        local_runner = SubprocessMongoRestoreRunner(executable=str(tools_wrapper))
        assert local_runner.version(timeout=45) == TOOLS_VERSION
        evidence["checks"]["tool_version"] = match.group(1)
        evidence["checks"]["subprocess_runner_version"] = TOOLS_VERSION

        root_env_file = temp_root / "mongo-root.env"
        descriptor = os.open(
            root_env_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600,
        )
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(
                f"MONGO_INITDB_ROOT_USERNAME={root_user}\n"
                f"MONGO_INITDB_ROOT_PASSWORD={root_password}\n"
            )
            stream.flush()
            os.fsync(stream.fileno())
        for name, network, volume in (
            (source_name, source_net, source_volume),
            (target_name, target_net, target_volume),
        ):
            _run([
                "run", "--detach", "--name", name,
                "--label", f"{LAB_LABEL}={project}",
                "--label", f"{LAB_LABEL}.role={'source' if name == source_name else 'target'}",
                "--network", network,
                "--volume", f"{volume}:/data/db",
                "--env-file", str(root_env_file),
                IMAGE, "--auth",
            ], env=env, timeout=90)
            created_containers.append(name)
        root_env_file.unlink()

        source_inspect = _inspect_ready_container(source_name, env)
        target_inspect = _inspect_ready_container(target_name, env)
        source_id, target_id = source_inspect["Id"], target_inspect["Id"]
        assert source_id != target_id
        _wait_for_mongo(source_id, env)
        _wait_for_mongo(target_id, env)
        _wait_for_mongo_on_network(
            source_name, network=source_net, project=project,
            state_dir=temp_root / "state", env=env,
        )
        _wait_for_mongo_on_network(
            target_name, network=target_net, project=project,
            state_dir=temp_root / "state", env=env,
        )
        evidence["phase"] = "bootstrap"
        source_roles = [
            {"resource": {"db": SOURCE_DATABASE, "collection": ""},
             "actions": ["listCollections"]},
            {"resource": {"db": SOURCE_DATABASE, "collection": "processed_pdfs"},
             "actions": ["find", "listIndexes"]},
            {"resource": {"db": SOURCE_DATABASE, "collection": "fs.files"},
             "actions": ["find", "listIndexes"]},
            {"resource": {"db": SOURCE_DATABASE, "collection": "fs.chunks"},
             "actions": ["find", "listIndexes"]},
        ]
        restore_roles = [
            {"resource": {"db": RESTORE_DATABASE, "collection": ""},
             "actions": ["listCollections"]},
            *[
                {"resource": {"db": RESTORE_DATABASE, "collection": name},
                 "actions": ["insert", "createIndex", "createCollection", "dropCollection"]}
                for name in COLLECTIONS
            ],
        ]
        source_uri = (
            f"mongodb://{root_user}:{quote(root_password, safe='')}@{source_name}:27017/"
            f"admin?authSource=admin&directConnection=true"
        )
        target_root_uri = (
            f"mongodb://{root_user}:{quote(root_password, safe='')}@{target_name}:27017/"
            "admin?authSource=admin&directConnection=true"
        )
        source_fixture = f"""
const client = new Mongo({json.dumps(source_uri)});
const database = client.getDB({json.dumps(SOURCE_DATABASE)});
database.runCommand({{createRole: "pdfinfra_backup_v1", privileges: {json.dumps(source_roles)}, roles: []}});
database.runCommand({{createUser: {json.dumps(backup_user)}, pwd: {json.dumps(backup_password)},
  roles: [{{role: "pdfinfra_backup_v1", db: {json.dumps(SOURCE_DATABASE)}}}]}});
const payloads = ["UERG", "UERG"];
for (let index=0; index<payloads.length; index++) {{
  const fileId = ObjectId();
  const docId = ObjectId();
  const filename = `fixture-${{index}}.pdf`;
  const checksum = index === 0 ? "fixture-sha256-1" : "fixture-sha256-2";
  database.getCollection("fs.files").insertOne({{
    _id: fileId, length: 3, chunkSize: 262144, uploadDate: new Date(),
    filename, metadata: {{checksum, size_bytes: 3}}
  }});
  database.getCollection("fs.chunks").insertOne({{
    _id: ObjectId(), files_id: fileId, n: 0, data: BinData(0, payloads[index])
  }});
  database.getCollection("processed_pdfs").insertOne({{
    _id: docId, filename, status: "completed", checksum,
    size_bytes: 3, file_id: fileId
  }});
}}
print("BOOTSTRAP_OK");
"""
        target_fixture = f"""
const client = new Mongo({json.dumps(target_root_uri)});
const database = client.getDB({json.dumps(RESTORE_DATABASE)});
database.runCommand({{createRole: "pdfinfra_restore_v1", privileges: {json.dumps(restore_roles)}, roles: []}});
database.runCommand({{createUser: {json.dumps(restore_user)}, pwd: {json.dumps(restore_password)},
  roles: [{{role: "pdfinfra_restore_v1", db: {json.dumps(RESTORE_DATABASE)}}}]}});
database.runCommand({{createUser: "restore_audit", pwd: {json.dumps(audit_password)},
  roles: [{{role: "read", db: {json.dumps(RESTORE_DATABASE)}}}]}});
print("BOOTSTRAP_OK");
"""
        assert "BOOTSTRAP_OK" in _run_mongosh_client(
            env=env, network=source_net, project=project,
            state_dir=temp_root / "state", script=source_fixture,
            name_prefix="source-bootstrap",
        )
        assert "BOOTSTRAP_OK" in _run_mongosh_client(
            env=env, network=target_net, project=project,
            state_dir=temp_root / "state", script=target_fixture,
            name_prefix="target-bootstrap",
        )
        evidence["phase"] = "audit_seed"

        backup_host_uri = (
            f"mongodb://{backup_user}:{quote(backup_password, safe='')}@{source_name}:27017/"
            f"{SOURCE_DATABASE}?authSource={SOURCE_DATABASE}&directConnection=true"
        )
        source_count_script = f"""
const db = new Mongo({json.dumps(backup_host_uri)}).getDB({json.dumps(SOURCE_DATABASE)});
print("LAB_RESULT:" + JSON.stringify({{
  counts: {{
    processed_pdfs: db.processed_pdfs.countDocuments({{}}),
    "fs.files": db.getCollection("fs.files").countDocuments({{}}),
    "fs.chunks": db.getCollection("fs.chunks").countDocuments({{}})
  }}
}}));
"""
        source_stats = json.loads(next(
            line[len("LAB_RESULT:"):] for line in _run_mongosh_client(
                env=env, network=source_net, project=project,
                state_dir=temp_root / "state", script=source_count_script,
                name_prefix="source-audit",
            ).splitlines() if line.startswith("LAB_RESULT:")
        ))
        source_counts = source_stats["counts"]
        version_output = _run(
            ["exec", source_id, "mongod", "--version"], env=env, timeout=10,
        ).stdout
        version_match = re.search(r"db version v([0-9.]+)", version_output)
        assert version_match, "source MongoDB version could not be verified"
        source_version = version_match.group(1)
        assert source_counts == {"processed_pdfs": 2, "fs.files": 2, "fs.chunks": 2}
        assert source_version == "8.0.38"
        evidence["checks"]["source_seed_counts"] = source_counts

        # Instance IDs and network/volume identities are captured from Docker,
        # never echoed from the target request.
        evidence["checks"]["instance_ids"] = {
            "source": source_id, "target": target_id,
        }

        backup_uri = (
            f"mongodb://{backup_user}:{quote(backup_password, safe='')}@localhost:27017/"
            f"{SOURCE_DATABASE}?authSource={SOURCE_DATABASE}&directConnection=true"
        )
        request = DumpRequest(
            uri=backup_uri, database=SOURCE_DATABASE, collections=COLLECTIONS,
        )
        journal_path = temp_root / "state" / "backup-journal.jsonl"
        journal = DurableJournal(journal_path)
        window = _LabWindow(journal)
        evidence["phase"] = "dump"
        dump_runner = DockerExecMongoDumpRunner(source_id)
        archive = asyncio.run(TemporaryMongoDump(
            dump_runner, temporary_directory=temp_root / "archives",
            timeout_seconds=120,
        ).dump(window, request))
        target_uri = (
            f"mongodb://{restore_user}:{quote(restore_password, safe='')}@{target_name}:27017/"
            f"{RESTORE_DATABASE}?authSource={RESTORE_DATABASE}"
            "&directConnection=true"
        )
        verifier = _LabArchiveVerifier(target_uri, RESTORE_DATABASE, str(tools_wrapper))
        evidence["phase"] = "publish_and_verify_archive"
        publisher = AtomicBackupPublisher(
            temp_root / "published", verifier,
            mongo_version=source_version, tools_version=TOOLS_VERSION,
            journal_path=journal_path,
        )
        published = asyncio.run(publisher.publish(
            archive, request=request, run_id=window.run_id, dump_succeeded=True,
        ))
        evidence["checks"]["backup_published"] = True
        manifest = json.loads((published / "manifest.json").read_text(encoding="utf-8"))
        assert manifest["database"] == SOURCE_DATABASE
        assert manifest["tools_version"] == TOOLS_VERSION
        assert manifest["size_bytes"] == (published / "archive.archive").stat().st_size
        assert hashlib.sha256((published / "archive.archive").read_bytes()).hexdigest() == manifest["sha256"]

        preflight = _RealRestorePreflight(
            env=env, source_container=source_id, target_container=target_id,
            target_network=target_net, source_network=source_net,
            target_volume=target_volume, target_name=target_name,
            source_name=source_name, target_uri=target_uri,
            restore_user=restore_user, project=project,
            state_dir=temp_root / "state",
        )
        evidence["phase"] = "authenticated_preflight"
        preflight_result = preflight.inspect(RestoreTarget(
            uri=target_uri, database=RESTORE_DATABASE,
            instance_id=target_id, allowlisted_instance_id=target_id,
            isolated=True, source_instance_id=source_id,
        ))
        assert preflight_result["source_reachable"] is False
        evidence["checks"]["authenticated_preflight"] = True
        evidence["checks"]["source_denied_from_runner_network"] = True
        target = RestoreTarget(
            uri=target_uri, database=RESTORE_DATABASE,
            instance_id=target_id, allowlisted_instance_id=target_id,
            isolated=True, source_instance_id=source_id,
        )
        restore = IsolatedBackupRestore(
            backup_root=temp_root / "published",
            lock_path=temp_root / "state" / "restore.lock",
            evidence_path=temp_root / "state" / "restore-evidence.json",
            allowlist={target_id}, database_allowlist={RESTORE_DATABASE},
            preflight=preflight, runner=local_runner,
            timeout_seconds=120,
        )
        confirmation = restore.confirmation(target, published, manifest["sha256"])
        evidence["phase"] = "negative_target_checks"
        with pytest.raises(RestoreError, match="target"):
            restore.restore(
                published, replace(target, instance_id=source_id),
                confirmation=confirmation, services_stopped=True,
            )
        evidence["checks"]["incorrect_target_rejected"] = True

        invalid_target = replace(
            target,
            uri=target_uri.replace(quote(restore_password, safe=""), "invalid-password"),
        )
        invalid_confirmation = restore.confirmation(
            invalid_target, published, manifest["sha256"],
        )
        with pytest.raises(RestoreError, match="preflight"):
            restore.restore(
                published, invalid_target, confirmation=invalid_confirmation,
                services_stopped=True,
            )
        evidence["checks"]["invalid_credentials_rejected"] = True

        evidence["phase"] = "restore"
        restore_result = restore.restore(
            published, target, confirmation=confirmation, services_stopped=True,
        )
        assert restore_result["status"] == "completed"
        assert restore_result["processing_enabled"] is False
        runner_ids = _run([
            "ps", "-aq", "--filter", f"label={LAB_LABEL}={project}",
            "--filter", f"label={LAB_LABEL}.role=restore-runner",
        ], env=env).stdout.splitlines()
        assert not runner_ids, "mongorestore runner container was not reaped"
        evidence["checks"]["runner_container_reaped"] = True
        evidence["phase"] = "audit_restore"
        target_audit_uri = (
            f"mongodb://restore_audit:{quote(audit_password, safe='')}@"
            f"{target_name}:27017/{RESTORE_DATABASE}"
            f"?authSource={RESTORE_DATABASE}&directConnection=true"
        )
        audit_script = f"""
const db = new Mongo({json.dumps(target_audit_uri)}).getDB({json.dumps(RESTORE_DATABASE)});
print("LAB_RESULT:" + JSON.stringify({{
  processed_pdfs: db.processed_pdfs.countDocuments({{}}),
  "fs.files": db.getCollection("fs.files").countDocuments({{}}),
  "fs.chunks": db.getCollection("fs.chunks").countDocuments({{}})
}}));
"""
        restored_counts = json.loads(next(
            line[len("LAB_RESULT:"):] for line in _run_mongosh_client(
                env=env, network=target_net, project=project,
                state_dir=temp_root / "state", script=audit_script,
                name_prefix="restore-audit",
            ).splitlines() if line.startswith("LAB_RESULT:")
        ))
        assert restored_counts == source_counts
        after_source = json.loads(next(
            line[len("LAB_RESULT:"):] for line in _run_mongosh_client(
                env=env, network=source_net, project=project,
                state_dir=temp_root / "state", script=source_count_script,
                name_prefix="source-audit-after",
            ).splitlines() if line.startswith("LAB_RESULT:")
        ))
        assert after_source["counts"] == source_counts
        evidence["checks"]["restored_counts"] = restored_counts
        evidence["checks"]["source_unchanged"] = True
        evidence["checks"]["processing_services_absent"] = True
        assert json.loads(
            restore.evidence_path.read_text(encoding="utf-8")
        )["processing_enabled"] is False
        evidence["checks"]["restore_evidence_sanitized"] = (
            restore_password not in restore.evidence_path.read_text(encoding="utf-8")
            and "mongodb://" not in restore.evidence_path.read_text(encoding="utf-8")
        )
        assert evidence["checks"]["restore_evidence_sanitized"]
        evidence["result"] = "passed"
    except BaseException as error:
        evidence["result"] = "failed"
        evidence["failure_type"] = type(error).__name__
        failure = re.sub(
            r"mongodb(?:\+srv)?://[^\s\"']+", "[redacted MongoDB URI]",
            str(error),
        )
        for secret in (root_password, backup_password, restore_password, audit_password):
            failure = failure.replace(secret, "[redacted]")
        evidence["failure"] = failure[:1000]
        verifier_result = getattr(locals().get("verifier"), "last_result", None)
        if verifier_result is not None:
            evidence["checks"]["archive_verifier"] = verifier_result
        resource_evidence = []
        for name in created_containers:
            result = _run(["inspect", name], env=env, check=False)
            if result.returncode == 0:
                inspected = json.loads(result.stdout)[0]
                resource_evidence.append({
                    "container": name,
                    "id": inspected.get("Id"),
                    "status": inspected.get("State", {}).get("Status"),
                    "exit_code": inspected.get("State", {}).get("ExitCode"),
                    "ports": inspected.get("NetworkSettings", {}).get("Ports"),
                    "port_bindings": inspected.get("HostConfig", {}).get("PortBindings"),
                })
        evidence["resource_evidence"] = resource_evidence
        raise
    finally:
        cleanup_errors = []
        if root_env_file is not None and root_env_file.exists():
            root_env_file.unlink()
        tagged = _run([
            "ps", "-aq", "--filter", f"label={LAB_LABEL}={project}",
        ], env=env, check=False)
        if tagged.returncode:
            cleanup_errors.append("container-enumeration")
            tagged_ids = []
        else:
            tagged_ids = tagged.stdout.splitlines()
        for container_id in tagged_ids:
            result = _run(["rm", "-f", container_id], env=env, check=False)
            inspected = _run(["inspect", container_id], env=env, check=False)
            if result.returncode and inspected.returncode == 0:
                cleanup_errors.append("container-removal")
            if inspected.returncode == 0:
                cleanup_errors.append("container-still-present")
        remaining = _run([
            "ps", "-aq", "--filter", f"label={LAB_LABEL}={project}",
        ], env=env, check=False)
        if remaining.returncode or remaining.stdout.strip():
            cleanup_errors.append("containers-remain")
        for name in reversed(created_volumes):
            result = _run(["volume", "rm", name], env=env, check=False)
            inspected = _run(["volume", "inspect", name], env=env, check=False)
            if inspected.returncode == 0:
                cleanup_errors.append(f"volume:{name}")
        for name in reversed(created_networks):
            result = _run(["network", "rm", name], env=env, check=False)
            inspected = _run(["network", "inspect", name], env=env, check=False)
            if inspected.returncode == 0:
                cleanup_errors.append(f"network:{name}")
        evidence["cleanup"] = "failed" if cleanup_errors else "complete"
        evidence["cleanup_errors"] = cleanup_errors
        if cleanup_errors:
            evidence["result"] = "failed"
        _write_private(evidence_path, evidence)
        print(f"RESTORE_LAB_EVIDENCE={evidence_path}")
        if evidence["result"] == "passed":
            import shutil
            shutil.rmtree(temp_root, ignore_errors=False)
        if cleanup_errors:
            raise RuntimeError("restore lab cleanup could not be confirmed")
