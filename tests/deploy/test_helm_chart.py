from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).parents[2]
DEPLOY = ROOT / "deploy"
VALUES = DEPLOY / "helm" / "tandemetry" / "values.yaml"
K3D_INFRASTRUCTURE = DEPLOY / "k3d" / "infrastructure.yaml"
COMPOSE = DEPLOY / "docker-compose.yml"


def compose_services() -> dict[str, dict[str, Any]]:
    loaded: dict[str, dict[str, dict[str, Any]]] = yaml.safe_load(COMPOSE.read_text())
    return loaded["services"]


def values() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(VALUES.read_text())
    return loaded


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
    topics = values()["kafka"]["topics"]
    script = kafka_init["command"][0]
    assert topics["image"] == kafka_init["image"]
    assert f"for topic in {topics['raw']} {topics['normalized']} {topics['attributed']};" in script
    assert (
        kafka_init["environment"]["TOPIC_PARTITIONS"]
        == f"${{KAFKA_TOPIC_PARTITIONS:-{topics['partitions']}}}"
    )
    assert kafka_init["environment"]["MAX_MESSAGE_BYTES"] == (
        f"${{KAFKA_MAX_MESSAGE_BYTES:-{values()['kafka']['maxMessageBytes']}}}"
    )
