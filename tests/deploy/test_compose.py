import configparser
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from tandemetry.cli import commands
from tandemetry.cli.base import MetricsExposingCommand
from tandemetry.settings import Settings

ROOT = Path(__file__).parents[2]
DEPLOY = ROOT / "deploy"
COMPOSE = DEPLOY / "docker-compose.yml"
GRAFANA = DEPLOY / "grafana"
PROMETHEUS_CONFIG = DEPLOY / "prometheus" / "prometheus.yml"
TEMPO_CONFIG = DEPLOY / "tempo" / "tempo.yaml"
OTLP_ENDPOINT_VARIABLE = "TANDEMETRY_OBSERVABILITY__OTLP_ENDPOINT"
TEMPO_RETENTION = "${TEMPO_RETENTION:-72h}"
INFRASTRUCTURE = {
    "kafka",
    "clickhouse",
    "postgres",
    "grafana",
    "prometheus",
    "tempo",
}
BUILT_IMAGES = {"tandemetry:dev", "tandemetry-grafana:dev"}
RETENTION_VARIABLE = "TANDEMETRY_RETENTION__EVENTS_DAYS"
METRICS_PORT_VARIABLE = "TANDEMETRY_OBSERVABILITY__METRICS_PORT"
APPLICATION = {"migrate", "serve", "normalize", "consume", "attribute"}
KAFKA_CLIENTS = APPLICATION - {"migrate"}
SLACK_REPORT = "slack-report"
SECRET_FILES = {
    "serve": ["serve.env"],
    "normalize": ["normalize.env"],
    SLACK_REPORT: ["report.env"],
}
TMP = "/tmp:size=64m"  # noqa: S108
DATABASE_USERS = {
    "migrate": {"CLICKHOUSE": "migrate", "POSTGRES": "migrate"},
    "serve": {"CLICKHOUSE": "serve", "POSTGRES": "serve"},
    "normalize": {},
    "consume": {"CLICKHOUSE": "consume"},
    "attribute": {"CLICKHOUSE": "attribute"},
}
EXACT_VERSION = r"\d+\.\d+\.\d+"
PINNED_IMAGE = r"[\w./-]+:v?\d+\.\d+(\.\d+)?"
GRAFANA_OUTBOUND_OFF = {
    ("analytics", "reporting_enabled"): "false",
    ("analytics", "check_for_updates"): "false",
    ("analytics", "check_for_plugin_updates"): "false",
    ("news", "news_feed_enabled"): "false",
    ("snapshots", "external_enabled"): "false",
    ("security", "disable_gravatar"): "true",
    ("plugins", "preinstall_disabled"): "true",
}


def services() -> dict[str, dict[str, Any]]:
    loaded: dict[str, dict[str, dict[str, Any]]] = yaml.safe_load(COMPOSE.read_text())
    return loaded["services"]


def test_plain_up_starts_only_infrastructure() -> None:
    without_profile = {name for name, spec in services().items() if "profiles" not in spec}
    assert without_profile == INFRASTRUCTURE
    assert all(services()[name]["profiles"] == ["app"] for name in APPLICATION)


def test_the_slack_report_runs_only_when_asked_and_holds_no_store_credentials() -> None:
    report = services()[SLACK_REPORT]
    assert report["profiles"] == ["report"]
    assert report["restart"] == "no"
    assert report["command"] == "report slack"
    assert report["environment"] == {"TANDEMETRY_REPORT__API_URL": "http://serve:8000"}


def test_published_ports_bind_localhost() -> None:
    ports = [port for spec in services().values() for port in spec.get("ports", [])]
    assert ports
    assert all(port.startswith("127.0.0.1:") for port in ports)


def test_application_containers_are_read_only_without_capabilities() -> None:
    for name in APPLICATION | {SLACK_REPORT}:
        spec = services()[name]
        assert spec["read_only"] is True, name
        assert spec["tmpfs"] == [TMP], name
        assert spec["cap_drop"] == ["ALL"], name
        assert spec["security_opt"] == ["no-new-privileges:true"], name


def test_long_running_services_restart_after_every_failure() -> None:
    assert {services()[name]["restart"] for name in KAFKA_CLIENTS} == {"on-failure"}


def test_outside_secrets_come_only_from_the_env_file_of_their_service() -> None:
    for name, spec in services().items():
        assert not any(key.startswith("TANDEMETRY_GITHUB__") for key in spec.get("environment", {}))
        env_files = [entry["path"] for entry in spec.get("env_file", [])]
        assert env_files == SECRET_FILES.get(name, []), name


@pytest.mark.parametrize(
    ("example", "settings"),
    [
        ("serve", {"WEBHOOK_SECRET"}),
        ("normalize", {"CLIENT_ID", "PRIVATE_KEY"}),
    ],
)
def test_example_env_files_name_only_the_secrets_of_their_service(
    example: str, settings: set[str]
) -> None:
    text = (COMPOSE.parent / f"{example}.env.example").read_text()
    assert set(re.findall(r"TANDEMETRY_GITHUB__(\w+)=", text)) == settings


def test_plain_up_has_no_one_shot_service_to_race_its_wait() -> None:
    for name, spec in services().items():
        assert "profiles" in spec or spec.get("restart") != "no", name
        for dependency, condition in spec.get("depends_on", {}).items():
            if condition["condition"] == "service_completed_successfully":
                assert "profiles" in services()[dependency], (name, dependency)


@pytest.mark.parametrize("service", sorted(KAFKA_CLIENTS))
def test_kafka_clients_wait_for_the_broker_and_its_topics(service: str) -> None:
    assert services()[service]["depends_on"]["kafka"] == {"condition": "service_healthy"}


@pytest.mark.parametrize("service", ["consume", "attribute", "serve"])
def test_clickhouse_clients_wait_for_the_schema(service: str) -> None:
    assert services()[service]["depends_on"]["migrate"]["condition"] == (
        "service_completed_successfully"
    )
    assert services()["migrate"]["depends_on"]["clickhouse"]["condition"] == "service_healthy"


def test_build_context_excludes_secrets_and_local_state() -> None:
    ignored = set((ROOT / ".dockerignore").read_text().split())
    assert {".git", ".venv", "**/*.env", "**/*.pem"} <= ignored


def test_grafana_image_pins_grafana_and_bakes_in_the_clickhouse_plugin() -> None:
    dockerfile = (GRAFANA / "Dockerfile").read_text()
    assert services()["grafana"]["build"] == "grafana"
    assert re.search(
        rf"^FROM grafana/grafana:{EXACT_VERSION}@sha256:[0-9a-f]{{64}}$", dockerfile, re.MULTILINE
    )
    assert re.search(rf"^ARG CLICKHOUSE_PLUGIN_VERSION={EXACT_VERSION}$", dockerfile, re.MULTILINE)
    assert "plugins install" in dockerfile
    assert dockerfile.rstrip().endswith("USER grafana")


def test_no_service_installs_grafana_plugins_at_runtime() -> None:
    runtime_installs = ("GF_INSTALL_PLUGINS", "GF_PLUGINS_PREINSTALL")
    for spec in services().values():
        assert not any(key.startswith(runtime_installs) for key in spec.get("environment", {}))


def test_grafana_makes_no_outbound_calls() -> None:
    config = configparser.ConfigParser()
    config.read(GRAFANA / "grafana.ini")
    assert {key: config.get(*key) for key in GRAFANA_OUTBOUND_OFF} == GRAFANA_OUTBOUND_OFF


def test_grafana_reads_clickhouse_as_the_read_only_user() -> None:
    provisioned = yaml.safe_load(
        (GRAFANA / "provisioning" / "datasources" / "clickhouse.yaml").read_text()
    )
    (datasource,) = provisioned["datasources"]
    assert datasource["uid"] == "clickhouse"
    assert datasource["editable"] is False
    assert datasource["jsonData"]["username"] == "grafana"
    assert datasource["secureJsonData"] == {"password": "$CLICKHOUSE_GRAFANA_PASSWORD"}


def test_clickhouse_loads_the_grafana_user_and_grafana_waits_for_it() -> None:
    clickhouse = services()["clickhouse"]
    assert (
        "./clickhouse/users.d/grafana.xml:/etc/clickhouse-server/users.d/grafana.xml:ro"
        in (clickhouse["volumes"])
    )
    assert "CLICKHOUSE_GRAFANA_PASSWORD" in clickhouse["environment"]
    assert services()["grafana"]["depends_on"]["clickhouse"]["condition"] == "service_healthy"


def test_grafana_mounts_only_its_provisioning_and_dashboards_read_only() -> None:
    assert services()["grafana"]["volumes"] == [
        "./grafana/provisioning/datasources:/etc/grafana/provisioning/datasources:ro",
        "./grafana/provisioning/dashboards:/etc/grafana/provisioning/dashboards:ro",
        "./grafana/dashboards:/etc/grafana/dashboards:ro",
    ]


def test_dashboards_are_provisioned_from_files_and_locked_in_the_ui() -> None:
    provisioned = yaml.safe_load(
        (GRAFANA / "provisioning" / "dashboards" / "tandemetry.yaml").read_text()
    )
    (provider,) = provisioned["providers"]
    assert provider["type"] == "file"
    assert (provider["allowUiUpdates"], provider["disableDeletion"]) == (False, False)
    assert provider["options"]["path"] == "/etc/grafana/dashboards"


def test_every_pulled_image_is_pinned_to_an_exact_version() -> None:
    pulled = {spec["image"] for spec in services().values()} - BUILT_IMAGES
    assert all(re.fullmatch(PINNED_IMAGE, image) for image in pulled), pulled


def test_prometheus_scrapes_every_command_that_serves_metrics() -> None:
    wired = commands(Settings.model_construct())
    exposing = {
        name for name, command in wired.items() if isinstance(command, MetricsExposingCommand)
    }
    scraped = {
        job["job_name"]: [
            target for config in job["static_configs"] for target in config["targets"]
        ]
        for job in yaml.safe_load(PROMETHEUS_CONFIG.read_text())["scrape_configs"]
    }
    assert scraped == {
        name: [f"{name}:{services()[name]['environment'][METRICS_PORT_VARIABLE]}"]
        for name in exposing
    }


def test_application_metrics_ports_stay_on_the_compose_network() -> None:
    for name in APPLICATION:
        port = str(services()[name]["environment"][METRICS_PORT_VARIABLE])
        assert not any(
            mapping.endswith(f":{port}") for mapping in services()[name].get("ports", [])
        )


def test_grafana_reads_prometheus_from_the_compose_network() -> None:
    provisioned = yaml.safe_load(
        (GRAFANA / "provisioning" / "datasources" / "prometheus.yaml").read_text()
    )
    (datasource,) = provisioned["datasources"]
    assert (datasource["uid"], datasource["url"]) == ("prometheus", "http://prometheus:9090")
    assert datasource["editable"] is False


def tempo_config() -> dict[str, Any]:
    loaded: dict[str, Any] = yaml.safe_load(TEMPO_CONFIG.read_text())
    return loaded


def test_application_exports_traces_to_tempo() -> None:
    otlp = tempo_config()["distributor"]["receivers"]["otlp"]["protocols"]
    assert list(otlp) == ["http"]
    port = otlp["http"]["endpoint"].rsplit(":", 1)[1]
    for name in APPLICATION:
        assert services()[name]["environment"][OTLP_ENDPOINT_VARIABLE] == f"http://tempo:{port}"


def test_tempo_keeps_traces_for_the_configured_retention_and_reports_no_usage() -> None:
    config = tempo_config()
    assert config["usage_report"]["reporting_enabled"] is False
    assert config["backend_worker"]["compaction"]["block_retention"] == TEMPO_RETENTION
    scheduled = config["backend_scheduler"]["provider"]["compaction"]["compaction"]
    assert scheduled["block_retention"] == TEMPO_RETENTION
    assert "-config.expand-env=true" in services()["tempo"]["command"]
    assert "tempo-data:/var/tempo" in services()["tempo"]["volumes"]


def test_grafana_reads_tempo_from_the_compose_network() -> None:
    provisioned = yaml.safe_load(
        (GRAFANA / "provisioning" / "datasources" / "tempo.yaml").read_text()
    )
    (datasource,) = provisioned["datasources"]
    port = tempo_config()["server"]["http_listen_port"]
    assert (datasource["uid"], datasource["type"]) == ("tempo", "tempo")
    assert datasource["url"] == f"http://tempo:{port}"
    assert datasource["editable"] is False


def test_the_broker_never_creates_a_topic_its_start_hook_did_not() -> None:
    assert services()["kafka"]["environment"]["KAFKA_AUTO_CREATE_TOPICS_ENABLE"] == "false"


def test_each_app_service_connects_to_each_store_only_as_its_own_user() -> None:
    for name, stores in DATABASE_USERS.items():
        environment = services()[name]["environment"]
        credentials = {key for key in environment if key.endswith(("__USERNAME", "__PASSWORD"))}
        assert credentials == {
            f"TANDEMETRY_{store}__{field}" for store in stores for field in ("USERNAME", "PASSWORD")
        }, name
        for store, user in stores.items():
            assert environment[f"TANDEMETRY_{store}__USERNAME"] == f"tandemetry_{user}"
            assert environment[f"TANDEMETRY_{store}__PASSWORD"] == (
                f"${{{store}_{user.upper()}_PASSWORD:?set in deploy/.env}}"
            )


def test_only_migrate_gets_the_event_retention() -> None:
    values = {
        name: value
        for name, spec in services().items()
        for variable, value in spec.get("environment", {}).items()
        if "RETENTION" in variable and name in APPLICATION
    }
    assert values == {"migrate": "${EVENT_RETENTION_DAYS:-0}"}
    assert RETENTION_VARIABLE in services()["migrate"]["environment"]


def test_postgres_applies_the_roles_script_whenever_it_starts() -> None:
    postgres = services()["postgres"]
    (hook,) = postgres["post_start"]
    assert "./postgres/roles.sql:/roles/roles.sql:ro" in postgres["volumes"]
    assert hook["user"] == "postgres"
    assert hook["command"][-1].startswith(
        'until pg_isready -h 127.0.0.1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'
    )
    assert "--file /roles/roles.sql" in hook["command"][-1]
    for user in ("MIGRATE", "SERVE"):
        variable = f"POSTGRES_{user}_PASSWORD"
        assert postgres["environment"][variable] == f"${{{variable}:?set in deploy/.env}}"
    assert services()["migrate"]["depends_on"]["postgres"] == {"condition": "service_healthy"}


def test_kafka_creates_the_topics_whenever_it_starts() -> None:
    (hook,) = services()["kafka"]["post_start"]
    script = hook["command"][-1]
    assert hook["user"] == "appuser"
    assert "until /opt/kafka/bin/kafka-cluster.sh api-versions" in script
    assert '|| { echo "kafka did not answer on localhost:9092" >&2; exit 1; }' in script
    assert script.index("done\n") < script.index("--create --if-not-exists")
    assert hook["environment"] == {
        "TOPIC_PARTITIONS": "${KAFKA_TOPIC_PARTITIONS:-3}",
        "MAX_MESSAGE_BYTES": "${KAFKA_MAX_MESSAGE_BYTES:-33554432}",
        "DEAD_LETTER_RETENTION_DAYS": "${KAFKA_DEAD_LETTER_RETENTION_DAYS:-30}",
    }


@pytest.mark.parametrize("days", ["0", "-1", "forever", "1.5", ""])
def test_kafka_refuses_a_retention_that_would_delete_dead_letters(days: str) -> None:
    (hook,) = services()["kafka"]["post_start"]
    bash, *arguments = hook["command"]
    refused = subprocess.run(
        [bash, *arguments[:-1], arguments[-1].replace("$$", "$")],
        env={"DEAD_LETTER_RETENTION_DAYS": days},
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert refused.returncode == 1
    assert "KAFKA_DEAD_LETTER_RETENTION_DAYS must be a whole number" in refused.stderr


def test_clickhouse_loads_the_workload_users_with_their_passwords() -> None:
    clickhouse = services()["clickhouse"]
    assert (
        "./clickhouse/users.d/tandemetry.xml:/etc/clickhouse-server/users.d/tandemetry.xml:ro"
        in clickhouse["volumes"]
    )
    for user in ("migrate", "consume", "attribute", "serve"):
        variable = f"CLICKHOUSE_{user.upper()}_PASSWORD"
        assert clickhouse["environment"][variable] == f"${{{variable}:?set in deploy/.env}}"
