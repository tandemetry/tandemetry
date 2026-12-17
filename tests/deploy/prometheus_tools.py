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


def promtool(directory: Path, command: str) -> tuple[int, str]:
    """The exit code and output of `promtool command` run in `directory`, mounted read-only."""
    container = (
        DockerContainer(prometheus_image())
        .with_kwargs(entrypoint="promtool", working_dir=MOUNTED)
        .with_command(command)
        .with_volume_mapping(str(directory), MOUNTED, "ro")
    )
    with container:
        exit_code: int = container.get_wrapped_container().wait()["StatusCode"]
        stdout, stderr = container.get_logs()
    return exit_code, (stdout + stderr).decode()
