"""Static Compose contracts for public admin-route and standalone exposure."""

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MAIN_COMPOSE = ROOT / "docker-compose.yml"
SINGLE_COMPOSE = ROOT / "docker-compose.single.yml"


def _service_block(source: str, service: str) -> str:
    match = re.search(
        rf"(?ms)^  {re.escape(service)}:\s*\n(.*?)(?=^  [A-Za-z0-9_-]+:|\Z)",
        source,
    )
    assert match is not None, f"missing Compose service: {service}"
    return match.group(1)


def _labels(service: str) -> list[str]:
    block = re.search(
        r"(?ms)^    labels:[ \t]*\n((?:^      (?:- .*|#.*)?\n?)+)",
        service,
    )
    if block is None:
        return []
    labels = re.findall(r"(?m)^      - (.+?)\s*$", block.group(1))
    return [label.strip().strip('"').strip("'") for label in labels]


def test_public_router_excludes_admin_routes_by_complete_path_segment():
    source = MAIN_COMPOSE.read_text(encoding="utf-8")
    service = _service_block(source, "document-service")
    router_labels = [
        label for label in _labels(service)
        if label.startswith("traefik.http.routers.")
    ]

    assert len(router_labels) == 2
    rule = next(label for label in router_labels if ".rule=" in label)
    assert "Host(`localhost`)" in rule
    assert "Host(`extract.universidad.localhost`)" in rule
    assert "!Path(`/admin`)" in rule
    assert "!PathPrefix(`/admin/`)" in rule
    assert "!PathPrefix(`/admin`)" not in rule


def test_public_route_keeps_root_and_partial_admin_prefix_paths():
    source = MAIN_COMPOSE.read_text(encoding="utf-8")
    service = _service_block(source, "document-service")
    rule = next(
        label for label in _labels(service)
        if label.startswith("traefik.http.routers.") and ".rule=" in label
    )

    assert "Host(`localhost`)" in rule
    assert "!Path(`/admin`)" in rule
    assert "!PathPrefix(`/admin/`)" in rule
    # Segment-based exclusions deliberately do not exclude /administrator.
    assert "!PathPrefix(`/admin`)" not in rule


def test_no_alternative_public_traefik_router_bypasses_admin_exclusion():
    source = MAIN_COMPOSE.read_text(encoding="utf-8")
    rules = [
        line for line in source.splitlines()
        if "traefik.http.routers." in line and ".rule=" in line
    ]

    assert len(rules) == 1
    assert "!Path(`/admin`)" in rules[0]
    assert "!PathPrefix(`/admin/`)" in rules[0]


def test_standalone_service_port_is_published_only_on_loopback():
    source = SINGLE_COMPOSE.read_text(encoding="utf-8")
    service = _service_block(source, "document-service")
    ports_block = re.search(r"(?ms)^    ports:[ \t]*\n((?:^      - .*\n?)+)", service)

    assert ports_block is not None
    published = re.findall(r"(?m)^      - ['\"]?(.+?)['\"]?\s*$", ports_block.group(1))
    assert published == ["127.0.0.1:${APP_PORT:-8000}:8000"]
    assert not re.search(r'(?m)^\s*-\s*"\$\{APP_PORT', ports_block.group(1))
    assert "replicas: 1" in service
