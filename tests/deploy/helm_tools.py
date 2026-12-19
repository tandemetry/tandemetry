from pathlib import Path
from typing import Any

import yaml
from testcontainers.core.container import DockerContainer

DEPLOY = Path(__file__).parents[2] / "deploy"
MOUNTED = "/deploy"
HELM_IMAGE = "alpine/helm:4.3.3"
CHART = "helm/tandemetry"
RELEASE = "t"
VALUES = DEPLOY / "helm" / "tandemetry" / "values.yaml"


def helm(*arguments: str) -> tuple[int, str]:
    """The exit code and output of `helm arguments` in the deploy directory, mounted read-only."""
    container = (
        DockerContainer(HELM_IMAGE)
        .with_kwargs(working_dir=MOUNTED)
        .with_command(list(arguments))
        .with_volume_mapping(str(DEPLOY), MOUNTED, "ro")
    )
    with container:
        exit_code: int = container.get_wrapped_container().wait()["StatusCode"]
        stdout, stderr = container.get_logs()
    return exit_code, (stdout + stderr).decode()


def rendered(*arguments: str) -> list[dict[str, Any]]:
    """The manifests `helm template` renders from the chart with extra `arguments`."""
    exit_code, output = helm("template", RELEASE, CHART, *arguments)
    assert exit_code == 0, output
    return [document for document in yaml.safe_load_all(output) if document]


def chart_values() -> dict[str, Any]:
    """The chart's default values."""
    loaded: dict[str, Any] = yaml.safe_load(VALUES.read_text())
    return loaded
