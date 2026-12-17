from pathlib import Path

import pytest
import yaml
from testcontainers.core.container import DockerContainer

pytestmark = pytest.mark.integration

DEPLOY = Path(__file__).parents[2] / "deploy"
PROMETHEUS = DEPLOY / "prometheus"
MOUNTED = "/etc/prometheus"


def prometheus_image() -> str:
    compose = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
    image: str = compose["services"]["prometheus"]["image"]
    return image


def promtool(command: str) -> tuple[int, str]:
    container = (
        DockerContainer(prometheus_image())
        .with_kwargs(entrypoint="promtool", working_dir=MOUNTED)
        .with_command(command)
        .with_volume_mapping(str(PROMETHEUS), MOUNTED, "ro")
    )
    with container:
        exit_code: int = container.get_wrapped_container().wait()["StatusCode"]
        stdout, stderr = container.get_logs()
    return exit_code, (stdout + stderr).decode()


def test_promtool_accepts_the_prometheus_config_and_its_rules() -> None:
    exit_code, output = promtool(f"check config {MOUNTED}/prometheus.yml")
    assert exit_code == 0, output
    assert "1 rule files found" in output, output


def test_the_alert_rules_fire_on_spikes_and_stay_quiet_otherwise() -> None:
    exit_code, output = promtool("test rules tests/tandemetry.test.yml")
    assert exit_code == 0, output
