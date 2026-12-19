from pathlib import Path
from typing import Any

import yaml

from tests.deploy.helm_tools import chart_values

ROOT = Path(__file__).parents[2]
DEPLOY = ROOT / "deploy"
K3D_INFRASTRUCTURE = DEPLOY / "k3d" / "infrastructure.yaml"
K3D_NAMESPACES = DEPLOY / "k3d" / "namespaces.yaml"
POD_SECURITY = "pod-security.kubernetes.io/"
COMPOSE = DEPLOY / "docker-compose.yml"


def compose_services() -> dict[str, dict[str, Any]]:
    loaded: dict[str, dict[str, dict[str, Any]]] = yaml.safe_load(COMPOSE.read_text())
    return loaded["services"]


def test_the_image_stops_on_the_signal_the_cli_handles() -> None:
    assert "STOPSIGNAL SIGINT" in (ROOT / "Dockerfile").read_text().splitlines()


def test_the_k3d_infrastructure_runs_the_compose_images() -> None:
    images = {
        document["metadata"]["name"]: document["spec"]["template"]["spec"]["containers"][0]["image"]
        for document in yaml.safe_load_all(K3D_INFRASTRUCTURE.read_text())
        if document["kind"] == "StatefulSet"
    }
    assert images == {name: compose_services()[name]["image"] for name in images}
    assert set(images) == {"kafka", "clickhouse", "postgres"}


def test_topics_match_the_compose_kafka_init() -> None:
    kafka_init = compose_services()["kafka-init"]
    topics = chart_values()["kafka"]["topics"]
    script = kafka_init["command"][0]
    assert topics["image"] == kafka_init["image"]
    assert f"for topic in {topics['raw']} {topics['normalized']} {topics['attributed']};" in script
    assert (
        kafka_init["environment"]["TOPIC_PARTITIONS"]
        == f"${{KAFKA_TOPIC_PARTITIONS:-{topics['partitions']}}}"
    )
    assert kafka_init["environment"]["MAX_MESSAGE_BYTES"] == (
        f"${{KAFKA_MAX_MESSAGE_BYTES:-{chart_values()['kafka']['maxMessageBytes']}}}"
    )


def test_the_image_runs_as_the_numeric_user_the_chart_declares() -> None:
    users = [
        line.removeprefix("USER ")
        for line in (ROOT / "Dockerfile").read_text().splitlines()
        if line.startswith("USER ")
    ]
    assert users == [str(chart_values()["image"]["runAsUser"])]


def test_k3d_enforces_restricted_for_the_app_and_baseline_for_the_data_stores() -> None:
    levels = {
        namespace["metadata"]["name"]: {
            label.removeprefix(POD_SECURITY): level
            for label, level in namespace["metadata"]["labels"].items()
            if label.startswith(POD_SECURITY)
        }
        for namespace in yaml.safe_load_all(K3D_NAMESPACES.read_text())
    }
    assert levels == {
        "tandemetry": dict.fromkeys(("enforce", "warn", "audit"), "restricted"),
        "tandemetry-data": dict.fromkeys(("enforce", "warn", "audit"), "baseline"),
    }
    stores = list(yaml.safe_load_all(K3D_INFRASTRUCTURE.read_text()))
    assert {store["metadata"]["namespace"] for store in stores} == {"tandemetry-data"}
