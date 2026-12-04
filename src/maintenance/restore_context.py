"""WSL-controlled helpers for the isolated restore network context.

Docker control stays in the caller. Workloads are attached to the one internal
destination network; this module never mounts or forwards the Docker socket.
"""
from __future__ import annotations

import json
import os
import stat
import subprocess
from dataclasses import dataclass

from src.maintenance.backup_restore import RestoreError


@dataclass(frozen=True)
class RestoreContext:
    """Verified Docker identities for one destination-only restore network."""

    container_id: str
    mongo_container_id: str
    network: str
    docker: str = "docker"

    def __post_init__(self):
        for name in ("container_id", "mongo_container_id", "network", "docker"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or any(c.isspace() for c in value):
                raise ValueError(f"{name} must be a non-empty Docker identity")
        if self.container_id == self.mongo_container_id:
            raise ValueError("restore context and MongoDB identities must differ")

    def inspect(self) -> dict:
        """Fail closed unless the context and Mongo are the only network peers."""
        context = _inspect_container(self.docker, self.container_id)
        mongo = _inspect_container(self.docker, self.mongo_container_id)
        if (
            context.get("State", {}).get("Running") is not True
            or mongo.get("State", {}).get("Running") is not True
        ):
            raise RestoreError("restore context or destination Mongo is not running")
        context_networks = context.get("NetworkSettings", {}).get("Networks", {})
        mongo_networks = mongo.get("NetworkSettings", {}).get("Networks", {})
        if set(context_networks) != {self.network} or set(mongo_networks) != {self.network}:
            raise RestoreError("restore context and Mongo must use only the destination network")
        if (
            context.get("HostConfig", {}).get("NetworkMode") != self.network
            or mongo.get("HostConfig", {}).get("NetworkMode") != self.network
        ):
            raise RestoreError("destination Mongo network identity changed")
        if context.get("HostConfig", {}).get("Privileged") is True:
            raise RestoreError("restore context must not run privileged")
        context_mounts = context.get("Mounts") or []
        configured_mounts = context.get("HostConfig", {}).get("Binds") or []
        socket_mount = False
        for mount in context_mounts:
            if not isinstance(mount, dict) or mount.get("Type") != "bind":
                continue
            source = str(mount.get("Source", ""))
            destination = str(mount.get("Destination", ""))
            if any(token in f"{source}:{destination}".lower() for token in (
                "docker.sock", ".sock",
            )):
                socket_mount = True
                break
            try:
                socket_mount = stat.S_ISSOCK(os.stat(source).st_mode)
            except OSError:
                socket_mount = False
            if socket_mount:
                break
        if any(
            ".sock" in str(value).lower()
            for value in (
                *configured_mounts,
                *(
                    f"{mount.get('Source', '')}:{mount.get('Destination', '')}"
                    for mount in context_mounts
                    if isinstance(mount, dict)
                ),
            )
        ) or socket_mount:
            raise RestoreError("Docker socket must not be mounted into restore context")
        ports = mongo.get("NetworkSettings", {}).get("Ports", {})
        bindings = mongo.get("HostConfig", {}).get("PortBindings") or {}
        context_ports = context.get("NetworkSettings", {}).get("Ports", {})
        context_bindings = context.get("HostConfig", {}).get("PortBindings") or {}
        if (
            any(value is not None for value in ports.values())
            or any(bindings.values())
            or any(value is not None for value in context_ports.values())
            or any(context_bindings.values())
        ):
            raise RestoreError("destination Mongo unexpectedly publishes a port")

        network = _inspect_network(self.docker, self.network)
        if network.get("Internal") is not True:
            raise RestoreError("restore destination network is not internal")
        expected = {self.container_id, self.mongo_container_id}
        members = set((network.get("Containers") or {}).keys())
        if members != expected:
            raise RestoreError("restore destination network membership changed")
        context_pid = context.get("State", {}).get("Pid")
        target_ip = mongo_networks[self.network].get("IPAddress")
        if type(context_pid) is not int or context_pid <= 0 or not target_ip:
            raise RestoreError("restore context or destination Mongo runtime identity is incomplete")
        return {
            "context": context,
            "mongo": mongo,
            "network": network,
            "context_pid": context_pid,
            "target_ip": target_ip,
            "network_members": sorted(members),
        }

    def verify_helper(self, container_id: str) -> dict:
        """Verify a tools helper shares exactly the restore_context net namespace."""
        helper = _inspect_container(self.docker, container_id)
        if helper.get("HostConfig", {}).get("NetworkMode") != (
            f"container:{self.container_id}"
        ):
            raise RestoreError("mongorestore helper is outside restore_context")
        ports = helper.get("NetworkSettings", {}).get("Ports", {})
        bindings = helper.get("HostConfig", {}).get("PortBindings") or {}
        if any(value is not None for value in ports.values()) or any(bindings.values()):
            raise RestoreError("mongorestore helper unexpectedly publishes a port")
        return helper


def _inspect_container(docker: str, container_id: str) -> dict:
    result = _run([docker, "inspect", container_id], timeout=15)
    try:
        value = json.loads(result.stdout)
    except (TypeError, ValueError) as error:
        raise RestoreError("Docker returned invalid container identity evidence") from error
    if not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], dict):
        raise RestoreError("Docker container identity evidence is ambiguous")
    if value[0].get("Id") != container_id:
        raise RestoreError("Docker container identity does not match restore context")
    return value[0]


def _inspect_network(docker: str, network_id: str) -> dict:
    result = _run([docker, "network", "inspect", network_id], timeout=15)
    try:
        value = json.loads(result.stdout)
    except (TypeError, ValueError) as error:
        raise RestoreError("Docker returned invalid network identity evidence") from error
    if not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], dict):
        raise RestoreError("Docker network identity evidence is ambiguous")
    if value[0].get("Name") != network_id:
        raise RestoreError("Docker network identity does not match restore context")
    return value[0]


def _run(command: list[str], *, timeout: float):
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout, check=False,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise RestoreError("Docker restore-context inspection failed") from error
    if result.returncode:
        raise RestoreError("Docker restore-context inspection was rejected")
    return result
