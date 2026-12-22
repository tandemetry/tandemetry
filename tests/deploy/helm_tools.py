from pathlib import Path
from typing import Any

import yaml
from testcontainers.core.container import DockerContainer

DEPLOY = Path(__file__).parents[2] / "deploy"
MOUNTED = "/deploy"
HELM_IMAGE = (
    "alpine/helm:4.3.3@sha256:7a67b35df96f2ebc295072d4748a82853224c8ea70eed5aaddc107482d0589ba"
)
CHART = "helm/tandemetry"
RELEASE = "t"
VALUES = DEPLOY / "helm" / "tandemetry" / "values.yaml"
PEERS = ("-f", "helm/ci-values.yaml")

REDIS_ON = ("--set", "redis.enabled=true")
SLACK_REPORT_ON = ("--set", "slackReport.enabled=true")

Manifest = dict[str, Any]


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


def template(*arguments: str) -> tuple[int, str]:
    """`helm template` of the chart with the CI NetworkPolicy peers and extra `arguments`."""
    return helm("template", RELEASE, CHART, *PEERS, *arguments)


def rendered(*arguments: str) -> list[dict[str, Any]]:
    """The manifests `helm template` renders from the chart with the CI peers and `arguments`."""
    exit_code, output = template(*arguments)
    assert exit_code == 0, output
    return [document for document in yaml.safe_load_all(output) if document]


def chart_values() -> dict[str, Any]:
    """The chart's default values."""
    loaded: dict[str, Any] = yaml.safe_load(VALUES.read_text())
    return loaded


def of_kind(manifests: list[Manifest], kind: str) -> dict[str, Manifest]:
    """The manifests of `kind`, by their `app.kubernetes.io/component` label."""
    return {
        manifest["metadata"]["labels"]["app.kubernetes.io/component"]: manifest
        for manifest in manifests
        if manifest["kind"] == kind
    }


def workloads(manifests: list[Manifest]) -> dict[str, Manifest]:
    """Every manifest that runs a pod, by component."""
    return {
        name: workload
        for kind in ("Deployment", "Job", "CronJob")
        for name, workload in of_kind(manifests, kind).items()
    }


def pod_template(manifest: Manifest) -> dict[str, Any]:
    """The pod template of a Deployment, Job or CronJob."""
    spec = manifest["spec"]
    template_of: dict[str, Any] = spec.get("jobTemplate", {}).get("spec", spec)["template"]
    return template_of


def container(manifest: Manifest) -> dict[str, Any]:
    """The only container of a Deployment's, Job's or CronJob's pod template."""
    (only,) = pod_template(manifest)["spec"]["containers"]
    result: dict[str, Any] = only
    return result
