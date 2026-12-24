import re
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

import yaml

from tests.conftest import REDIS_IMAGE, REDIS_START
from tests.deploy.helm_tools import chart_values

ROOT = Path(__file__).parents[2]
DEPLOY = ROOT / "deploy"
K3D_INFRASTRUCTURE = DEPLOY / "k3d" / "infrastructure.yaml"
K3D_NAMESPACES = DEPLOY / "k3d" / "namespaces.yaml"
POD_SECURITY = "pod-security.kubernetes.io/"
CLICKHOUSE_USERS = DEPLOY / "clickhouse" / "users.d" / "tandemetry.xml"
POSTGRES_ROLES = DEPLOY / "postgres" / "roles.sql"
README = DEPLOY / "README.md"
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


def test_topics_match_the_compose_kafka_start_hook() -> None:
    kafka = compose_services()["kafka"]
    (hook,) = kafka["post_start"]
    topics = chart_values()["kafka"]["topics"]
    script = hook["command"][-1]
    assert topics["image"] == kafka["image"]
    assert f"for topic in {topics['raw']} {topics['normalized']};" in script
    dead_letters = topics["deadLetters"]
    assert f"for topic in {dead_letters['raw']} {dead_letters['normalized']};" in script
    assert hook["environment"]["DEAD_LETTER_RETENTION_DAYS"] == (
        f"${{KAFKA_DEAD_LETTER_RETENTION_DAYS:-{dead_letters['retentionDays']}}}"
    )
    assert (
        hook["environment"]["TOPIC_PARTITIONS"]
        == f"${{KAFKA_TOPIC_PARTITIONS:-{topics['partitions']}}}"
    )
    assert hook["environment"]["MAX_MESSAGE_BYTES"] == (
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


def test_the_chart_names_the_users_the_store_configs_create() -> None:
    chart = chart_values()
    clickhouse = {user["username"] for user in chart["clickhouse"]["users"].values()}
    postgres = {user["username"] for user in chart["postgres"]["users"].values()}
    assert {user for user, _ in xml_grants()} == clickhouse
    assert set(re.findall(r"CREATE ROLE (\w+) LOGIN", POSTGRES_ROLES.read_text())) == postgres


def xml_grants() -> set[tuple[str, str]]:
    users = ElementTree.parse(CLICKHOUSE_USERS).getroot().find("users")  # noqa: S314
    assert users is not None
    return {(user.tag, query.text or "") for user in users for query in user.iter("query")}


def documented_grants() -> set[tuple[str, str]]:
    production = README.read_text().split("## Database users in production", 1)[1]
    sql = production.split("```sql", 1)[1].split("```", 1)[0]
    return {
        (user, f"GRANT {grant}")
        for grant, user in re.findall(r"^GRANT (.+) TO (\w+);$", sql, re.MULTILINE)
    }


def test_the_production_grants_in_the_readme_match_the_users_file() -> None:
    assert documented_grants() == xml_grants()


def test_the_k3d_postgres_serves_tls_for_the_require_mode_the_k3d_values_choose() -> None:
    (postgres,) = [
        document
        for document in yaml.safe_load_all(K3D_INFRASTRUCTURE.read_text())
        if document["kind"] == "StatefulSet" and document["metadata"]["name"] == "postgres"
    ]
    arguments = postgres["spec"]["template"]["spec"]["containers"][0]["args"]
    settings = dict(argument.split("=", 1) for argument in arguments[1::2])
    assert arguments[::2] == ["-c"] * len(settings)
    assert settings["ssl"] == "on"
    assert {"ssl_cert_file", "ssl_key_file"} <= set(settings)
    k3d_values = yaml.safe_load((DEPLOY / "k3d" / "values.yaml").read_text())
    assert k3d_values["postgres"]["sslMode"] == "require"


def test_k3d_runs_the_tested_redis_without_root_through_the_shared_start_script() -> None:
    (redis,) = [
        document
        for document in yaml.safe_load_all(K3D_INFRASTRUCTURE.read_text())
        if document["kind"] == "Deployment"
    ]
    pod = redis["spec"]["template"]["spec"]
    (only,) = pod["containers"]
    assert only["image"] == REDIS_IMAGE
    assert only["command"] == ["sh", f"/redis/{REDIS_START.name}"]
    assert pod["securityContext"]["runAsNonRoot"] is True


def test_the_chart_names_the_redis_user_and_prefix_the_start_script_allows() -> None:
    redis = chart_values()["redis"]
    script = REDIS_START.read_text()
    assert f"user {redis['users']['serve']['username']} on" in script
    assert f"~{redis['keyPrefix']}:ratelimit:*" in script


def test_the_redis_acl_in_the_readme_is_the_one_the_tests_run_with() -> None:
    (documented,) = re.findall(
        r"^ACL SETUSER tandemetry_serve on \S+ (.+)$", README.read_text(), re.M
    )
    assert documented in REDIS_START.read_text()
