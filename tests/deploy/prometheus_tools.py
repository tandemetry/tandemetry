from collections.abc import Mapping
from pathlib import Path

import yaml
from testcontainers.core.container import DockerContainer

DEPLOY = Path(__file__).parents[2] / "deploy"
MOUNTED = "/etc/prometheus"


def prometheus_image() -> str:
    """The Prometheus image the compose stack runs."""
    compose = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
    image: str = compose["services"]["prometheus"]["image"]
    return image


def prometheus_files() -> dict[Path, str]:
    """The files the compose stack mounts into Prometheus, by their path in `deploy`."""
    compose = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
    binds = [
        volume.split(":")
        for volume in compose["services"]["prometheus"]["volumes"]
        if volume.startswith("./")
    ]
    return {DEPLOY / source: target for source, target, _ in binds}


def promtool(mounts: Mapping[Path, str], command: str, directory: str = MOUNTED) -> tuple[int, str]:
    """The exit code and output of `promtool command` run in `directory`, `mounts` read-only."""
    container = (
        DockerContainer(prometheus_image())
        .with_kwargs(entrypoint="promtool", working_dir=directory)
        .with_command(command)
    )
    for source, target in mounts.items():
        container.with_volume_mapping(str(source), target, "ro")
    with container:
        exit_code: int = container.get_wrapped_container().wait()["StatusCode"]
        stdout, stderr = container.get_logs()
    return exit_code, (stdout + stderr).decode()
