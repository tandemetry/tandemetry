from pathlib import Path

import pytest
import yaml
from testcontainers.core.container import DockerContainer

pytestmark = pytest.mark.integration

DEPLOY = Path(__file__).parents[2] / "deploy"
CONFIG = DEPLOY / "prometheus" / "prometheus.yml"
MOUNTED_CONFIG = "/etc/prometheus/prometheus.yml"


def prometheus_image() -> str:
    compose = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
    image: str = compose["services"]["prometheus"]["image"]
    return image


def test_promtool_accepts_the_prometheus_config() -> None:
    container = (
        DockerContainer(prometheus_image())
        .with_kwargs(entrypoint="promtool")
        .with_command(f"check config {MOUNTED_CONFIG}")
        .with_volume_mapping(str(CONFIG), MOUNTED_CONFIG, "ro")
    )
    with container:
        exit_code = container.get_wrapped_container().wait()["StatusCode"]
        stdout, stderr = container.get_logs()
    assert exit_code == 0, (stdout + stderr).decode()
