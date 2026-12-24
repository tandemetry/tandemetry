import json
import re
from ipaddress import ip_address

import pytest
import yaml
from pydantic import BaseModel

from tandemetry.cli import commands
from tandemetry.cli.base import FAILED_EXIT_CODE, MetricsExposingCommand
from tandemetry.settings import ENV_NESTED_DELIMITER, ENV_PREFIX, Settings
from tests.deploy.helm_tools import (
    CHART,
    PEERS,
    REDIS_ON,
    SLACK_REPORT_ON,
    Manifest,
    chart_values,
    container,
    helm,
    of_kind,
    pod_template,
    rendered,
    template,
    workloads,
)
from tests.deploy.prometheus_tools import prometheus_files

pytestmark = pytest.mark.integration

K3D_VALUES = "k3d/values.yaml"
CRONJOB_NAME_LIMIT = 52
HOOKS = "pre-install,pre-upgrade"
SCRAM_ENV = "TANDEMETRY_KAFKA__SASL_PASSWORD"
SECRET_ENV = {
    "serve": {
        "TANDEMETRY_GITHUB__WEBHOOK_SECRET",
        SCRAM_ENV,
        "TANDEMETRY_CLICKHOUSE__PASSWORD",
        "TANDEMETRY_POSTGRES__PASSWORD",
        "TANDEMETRY_REDIS__PASSWORD",
    },
    "normalize": {
        SCRAM_ENV,
        "TANDEMETRY_GITHUB__CLIENT_ID",
        "TANDEMETRY_GITHUB__PRIVATE_KEY",
    },
    "consume": {SCRAM_ENV, "TANDEMETRY_CLICKHOUSE__PASSWORD"},
    "attribute": {SCRAM_ENV, "TANDEMETRY_CLICKHOUSE__PASSWORD"},
    "migrate": {"TANDEMETRY_CLICKHOUSE__PASSWORD", "TANDEMETRY_POSTGRES__PASSWORD"},
    "kafka-topics": {"KAFKA_PASSWORD"},
    "replay": {SCRAM_ENV},
    "slack-report": {"TANDEMETRY_REPORT__API_KEY", "TANDEMETRY_REPORT__SLACK__WEBHOOK_URL"},
}
SECRET_WORDS = ("PASSWORD", "SECRET", "PRIVATE_KEY", "CLIENT_ID", "API_KEY", "WEBHOOK_URL")
PLACEHOLDER = "https://from-a-secret.test"

KEDA_ON = ("--set", "keda.enabled=true")
LAG_THRESHOLDS = {"normalize": "50", "consume": "500", "attribute": "500"}
CONSUMED = {
    "normalize": ("TANDEMETRY_KAFKA__RAW_TOPIC", "TANDEMETRY_KAFKA__NORMALIZER_GROUP"),
    "consume": ("TANDEMETRY_KAFKA__EVENTS_TOPIC", "TANDEMETRY_KAFKA__CONSUMER_GROUP"),
    "attribute": ("TANDEMETRY_KAFKA__EVENTS_TOPIC", "TANDEMETRY_KAFKA__ATTRIBUTION_GROUP"),
}

TMP = "/tmp"  # noqa: S108
RESTRICTED_CONTAINER = {
    "allowPrivilegeEscalation": False,
    "readOnlyRootFilesystem": True,
    "capabilities": {"drop": ["ALL"]},
}


@pytest.fixture(scope="module")
def manifests() -> list[Manifest]:
    return rendered(*SLACK_REPORT_ON, *REDIS_ON)


def env_names(manifest: Manifest) -> set[str]:
    return {variable["name"] for variable in container(manifest).get("env", [])}


@pytest.mark.parametrize("values", [(), ("-f", K3D_VALUES), SLACK_REPORT_ON])
def test_the_chart_lints_strictly(values: tuple[str, ...]) -> None:
    exit_code, output = helm("lint", "--strict", CHART, *PEERS, *values)
    assert exit_code == 0, output


def test_every_long_running_command_is_a_deployment_running_it(
    manifests: list[Manifest],
) -> None:
    wired = commands(Settings.model_construct())
    exposing = {
        name for name, command in wired.items() if isinstance(command, MetricsExposingCommand)
    }
    deployments = of_kind(manifests, "Deployment")
    assert set(deployments) == exposing
    for name, deployment in deployments.items():
        assert container(deployment)["args"] == [name]


def test_every_pod_has_bounded_resources_and_no_api_token(manifests: list[Manifest]) -> None:
    for name, workload in workloads(manifests).items():
        assert pod_template(workload)["spec"]["automountServiceAccountToken"] is False, name
        resources = container(workload)["resources"]
        assert {"cpu", "memory"} <= set(resources["requests"]), name
        assert {"cpu", "memory"} <= set(resources["limits"]), name
    for name, deployment in of_kind(manifests, "Deployment").items():
        probed = container(deployment)
        assert probed["livenessProbe"]["httpGet"] == probed["readinessProbe"]["httpGet"], name


@pytest.mark.parametrize("values", [(), ("-f", K3D_VALUES), KEDA_ON, SLACK_REPORT_ON, REDIS_ON])
def test_every_pod_meets_pod_security_restricted_with_only_tmp_writable(
    values: tuple[str, ...],
) -> None:
    chart = chart_values()
    users = {"kafka-topics": chart["kafka"]["topics"]["runAsUser"]}
    for name, workload in workloads(rendered(*values)).items():
        pod = pod_template(workload)["spec"]
        user = users.get(name, chart["image"]["runAsUser"])
        assert pod["securityContext"] == {
            "runAsNonRoot": True,
            "runAsUser": user,
            "runAsGroup": user,
            "seccompProfile": {"type": "RuntimeDefault"},
        }, name
        assert container(workload)["securityContext"] == RESTRICTED_CONTAINER, name
        assert container(workload)["volumeMounts"] == [{"name": "tmp", "mountPath": TMP}], name
        assert pod["volumes"] == [{"name": "tmp", "emptyDir": dict(chart["tmp"])}], name


def test_the_kafka_cli_writes_its_logs_to_tmp(manifests: list[Manifest]) -> None:
    env = {
        variable["name"]: variable.get("value")
        for variable in container(of_kind(manifests, "Job")["kafka-topics"])["env"]
    }
    assert env["LOG_DIR"].startswith(f"{TMP}/")


def test_workers_are_probed_and_scraped_on_their_metrics_port(manifests: list[Manifest]) -> None:
    for name, deployment in of_kind(manifests, "Deployment").items():
        probed = container(deployment)
        port = next(port for port in probed["ports"] if port["name"] == "metrics")
        env = {variable["name"]: variable.get("value") for variable in probed["env"]}
        assert env["TANDEMETRY_OBSERVABILITY__METRICS_PORT"] == str(port["containerPort"])
        assert ip_address(env["TANDEMETRY_OBSERVABILITY__METRICS_HOST"]).is_unspecified
        annotations = deployment["spec"]["template"]["metadata"]["annotations"]
        assert annotations["prometheus.io/port"] == str(port["containerPort"]), name
        expected = "/healthz" if name == "serve" else "/metrics"
        assert probed["livenessProbe"]["httpGet"]["path"] == expected, name


def test_topics_are_created_before_migrations_and_both_before_the_services(
    manifests: list[Manifest],
) -> None:
    jobs = of_kind(manifests, "Job")
    annotations = {name: job["metadata"]["annotations"] for name, job in jobs.items()}
    assert {name: notes["helm.sh/hook"] for name, notes in annotations.items()} == {
        "kafka-topics": HOOKS,
        "migrate": HOOKS,
    }
    weights = {name: int(notes["helm.sh/hook-weight"]) for name, notes in annotations.items()}
    assert weights["kafka-topics"] < weights["migrate"]
    for job in jobs.values():
        assert job["spec"]["template"]["spec"]["restartPolicy"] == "Never"


def test_topic_creation_can_be_left_to_the_platform() -> None:
    jobs = of_kind(rendered("--set", "kafka.topics.create=false"), "Job")
    assert set(jobs) == {"migrate"}


def test_each_workload_reads_exactly_its_secrets_and_only_by_reference(
    manifests: list[Manifest],
) -> None:
    for name, workload in workloads(manifests).items():
        variables = container(workload)["env"]
        referenced = {variable["name"] for variable in variables if "valueFrom" in variable}
        assert referenced == SECRET_ENV[name], name
        for variable in variables:
            if any(word in variable["name"] for word in SECRET_WORDS):
                assert "value" not in variable, variable["name"]


DATABASE_USERS = {
    "migrate": {"clickhouse": "migrate", "postgres": "migrate"},
    "serve": {"clickhouse": "serve", "postgres": "serve", "redis": "serve"},
    "consume": {"clickhouse": "consume"},
    "attribute": {"clickhouse": "attribute"},
}


def test_each_workload_connects_to_each_store_as_its_own_user(manifests: list[Manifest]) -> None:
    chart = chart_values()
    for name, workload in workloads(manifests).items():
        env = {variable["name"]: variable for variable in container(workload).get("env", [])}
        for store, user in DATABASE_USERS.get(name, {}).items():
            configured = chart[store]["users"][user]
            prefix = f"TANDEMETRY_{store.upper()}__"
            assert env[f"{prefix}USERNAME"]["value"] == configured["username"], name
            reference = env[f"{prefix}PASSWORD"]["valueFrom"]["secretKeyRef"]
            assert reference == configured["passwordSecret"], name


@pytest.mark.parametrize("store", ["kafka", "clickhouse", "postgres", "redis"])
def test_a_missing_store_user_fails_the_render_by_name(store: str) -> None:
    exit_code, output = template(*REDIS_ON, "--set", f"{store}.users.serve=null")
    assert exit_code != 0
    assert f"{store}.users.serve is required" in output


def setting_exists(name: str) -> bool:
    model: type[BaseModel] = Settings
    *sections, field = name.removeprefix(ENV_PREFIX).lower().split(ENV_NESTED_DELIMITER)
    for section in sections:
        annotation = model.model_fields[section].annotation
        assert isinstance(annotation, type) and issubclass(annotation, BaseModel), name
        model = annotation
    return field in model.model_fields


def test_every_rendered_setting_is_one_the_service_reads(manifests: list[Manifest]) -> None:
    names = {name for workload in workloads(manifests).values() for name in env_names(workload)}
    settings = {name for name in names if name.startswith(ENV_PREFIX)}
    assert settings
    assert all(setting_exists(name) for name in settings), sorted(settings)


def test_extra_env_reaches_only_its_workload_with_numbers_intact() -> None:
    extra = json.dumps(
        {"TANDEMETRY_KAFKA__MAX_BATCH_RECORDS": 26214400, "TANDEMETRY_KAFKA__POLL_TIMEOUT_MS": 250}
    )
    deployments = of_kind(rendered("--set-json", f"workers.consume.env={extra}"), "Deployment")
    values = {
        name: {variable["name"]: variable.get("value") for variable in container(deployment)["env"]}
        for name, deployment in deployments.items()
    }
    assert values["consume"]["TANDEMETRY_KAFKA__MAX_BATCH_RECORDS"] == "26214400"
    assert values["consume"]["TANDEMETRY_KAFKA__POLL_TIMEOUT_MS"] == "250"
    others = {name for name, env in values.items() if "TANDEMETRY_KAFKA__MAX_BATCH_RECORDS" in env}
    assert others == {"consume"}


def test_extra_env_cannot_override_a_setting_the_chart_owns() -> None:
    exit_code, output = template("--set", "serve.env.TANDEMETRY_API__PORT=9000")
    assert exit_code != 0
    assert "TANDEMETRY_API__PORT is set by the chart" in output


def test_every_container_sets_each_variable_once(manifests: list[Manifest]) -> None:
    for name, workload in workloads(manifests).items():
        names = [variable["name"] for variable in container(workload).get("env", [])]
        assert len(names) == len(set(names)), name


@pytest.mark.parametrize("values", [(), ("-f", K3D_VALUES), SLACK_REPORT_ON])
def test_every_rendered_value_is_one_the_service_accepts(
    values: tuple[str, ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    for workload in workloads(rendered(*values)).values():
        settings = {
            variable["name"]: variable.get("value", PLACEHOLDER)
            for variable in container(workload).get("env", [])
            if variable["name"].startswith(ENV_PREFIX)
        }
        with monkeypatch.context() as patched:
            for variable, value in settings.items():
                patched.setenv(variable, value)
            Settings()


def test_event_retention_reaches_only_the_migrate_job() -> None:
    manifests = workloads(rendered("--set", "clickhouse.eventRetentionDays=365"))
    values = {
        name: variable["value"]
        for name, workload in manifests.items()
        for variable in container(workload).get("env", [])
        if variable["name"] == "TANDEMETRY_RETENTION__EVENTS_DAYS"
    }
    assert values == {"migrate": "365"}


def images(*arguments: str) -> set[str]:
    manifests = rendered(*arguments)
    pods = [*of_kind(manifests, "Deployment").values(), of_kind(manifests, "Job")["migrate"]]
    return {container(pod)["image"] for pod in pods}


def test_a_digest_pins_the_released_image() -> None:
    digest = f"sha256:{'a' * 64}"
    (released,) = images()
    assert released.startswith("ghcr.io/tandemetry/tandemetry:")
    assert images("--set", f"image.digest={digest}") == {f"{released}@{digest}"}


def test_k3d_values_run_the_locally_built_image_against_the_in_cluster_kafka() -> None:
    deployments = of_kind(rendered("-f", K3D_VALUES), "Deployment")
    for deployment in deployments.values():
        assert container(deployment)["image"] == "tandemetry:dev"
        assert container(deployment)["imagePullPolicy"] == "Never"


def test_without_keda_the_workers_keep_their_replica_count(manifests: list[Manifest]) -> None:
    assert not of_kind(manifests, "ScaledObject")
    for name, deployment in of_kind(manifests, "Deployment").items():
        assert deployment["spec"]["replicas"] == 1, name


def test_keda_scales_each_worker_on_the_lag_of_the_group_and_topic_it_reads() -> None:
    manifests = rendered(*KEDA_ON)
    deployments = of_kind(manifests, "Deployment")
    scaled = of_kind(manifests, "ScaledObject")
    assert set(scaled) == set(CONSUMED)
    for name, scaledobject in scaled.items():
        env = {
            variable["name"]: variable.get("value")
            for variable in container(deployments[name])["env"]
        }
        topic, group = CONSUMED[name]
        spec = scaledobject["spec"]
        (trigger,) = spec["triggers"]
        assert spec["scaleTargetRef"]["name"] == deployments[name]["metadata"]["name"]
        assert trigger["type"] == "kafka"
        assert trigger["metadata"]["topic"] == env[topic]
        assert trigger["metadata"]["consumerGroup"] == env[group]
        assert trigger["metadata"]["bootstrapServers"] == env["TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS"]
        assert trigger["metadata"]["allowIdleConsumers"] == "false"
        assert trigger["metadata"]["lagThreshold"] == LAG_THRESHOLDS[name]
        assert trigger["metadata"]["offsetResetPolicy"] == "earliest"
        behavior = spec["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
        assert behavior["scaleDown"]["stabilizationWindowSeconds"] == 300


def test_keda_never_runs_more_consumers_than_partitions_nor_fewer_than_one() -> None:
    scaled = of_kind(rendered(*KEDA_ON, "--set", "kafka.topics.partitions=6"), "ScaledObject")
    for name, scaledobject in scaled.items():
        assert scaledobject["spec"]["maxReplicaCount"] == 6, name
        assert scaledobject["spec"]["minReplicaCount"] == 1, name


def test_with_keda_helm_leaves_worker_replicas_to_the_autoscaler() -> None:
    deployments = of_kind(rendered(*KEDA_ON), "Deployment")
    assert deployments["serve"]["spec"]["replicas"] == 1
    for name in CONSUMED:
        assert "replicas" not in deployments[name]["spec"], name


def test_k3d_values_scale_on_lag_through_a_kafka_address_resolvable_from_any_namespace() -> None:
    scaled = of_kind(rendered("-f", K3D_VALUES), "ScaledObject")
    assert set(scaled) == set(CONSUMED)
    for scaledobject in scaled.values():
        (trigger,) = scaledobject["spec"]["triggers"]
        assert ".svc.cluster.local:" in trigger["metadata"]["bootstrapServers"]


@pytest.mark.parametrize(
    ("setting", "message"),
    [
        ("workers.consume.replicas=4", "workers.consume.replicas must be between 1 and"),
        ("workers.consume.replicas=0", "workers.consume.replicas must be between 1 and"),
        ("workers.normalize.lagThreshold=0", "workers.normalize.lagThreshold must be a positive"),
    ],
)
def test_keda_refuses_a_range_the_autoscaler_would_reject(setting: str, message: str) -> None:
    exit_code, output = template(*KEDA_ON, "--set", setting)
    assert exit_code != 0
    assert message in output


KAFKA_CLIENTS = ("serve", "normalize", "consume", "attribute", "replay")
CA_SECRETS = {
    "kafka": "kafka-ca",
    "clickhouse": "clickhouse-ca",
    "postgres": "postgres-ca",
    "redis": "redis-ca",
}
WITH_CA_SECRETS = tuple(
    argument
    for store, secret in CA_SECRETS.items()
    for argument in ("--set", f"{store}.caSecret={secret}")
)
STORES_USED = {
    "serve": {"kafka", "clickhouse", "postgres", "redis"},
    "normalize": {"kafka"},
    "consume": {"kafka", "clickhouse"},
    "attribute": {"kafka", "clickhouse"},
    "migrate": {"clickhouse", "postgres"},
    "kafka-topics": {"kafka"},
    "replay": {"kafka"},
    "slack-report": set(),
}


def literal_env(manifest: Manifest) -> dict[str, str | None]:
    return {variable["name"]: variable.get("value") for variable in container(manifest)["env"]}


def test_by_default_every_connection_is_encrypted_verified_and_authenticated(
    manifests: list[Manifest],
) -> None:
    chart = chart_values()
    for name, workload in workloads(manifests).items():
        env = literal_env(workload)
        if name in KAFKA_CLIENTS:
            assert env["TANDEMETRY_KAFKA__SECURITY_PROTOCOL"] == "SASL_SSL", name
            assert env["TANDEMETRY_KAFKA__SASL_MECHANISM"] == "SCRAM-SHA-512", name
            user = chart["kafka"]["users"][name]
            assert env["TANDEMETRY_KAFKA__SASL_USERNAME"] == user["username"], name
            password = container(workload)["env"]
            (reference,) = [v["valueFrom"] for v in password if v["name"] == SCRAM_ENV]
            assert reference["secretKeyRef"] == user["passwordSecret"], name
        if "TANDEMETRY_CLICKHOUSE__HOST" in env:
            assert env["TANDEMETRY_CLICKHOUSE__SECURE"] == "true", name
            assert env["TANDEMETRY_CLICKHOUSE__PORT"] == "8443", name
        if "TANDEMETRY_POSTGRES__HOST" in env:
            assert env["TANDEMETRY_POSTGRES__SSL_MODE"] == "verify-full", name
        if "TANDEMETRY_REDIS__HOST" in env:
            assert env["TANDEMETRY_REDIS__SECURE"] == "true", name
    topics = literal_env(of_kind(manifests, "Job")["kafka-topics"])
    assert topics["SECURITY_PROTOCOL"] == "SASL_SSL"
    assert topics["KAFKA_USERNAME"] == chart["kafka"]["users"]["topics"]["username"]


def test_k3d_opts_out_of_transport_security_explicitly() -> None:
    k3d = workloads(rendered("-f", K3D_VALUES))
    for name, workload in k3d.items():
        env = literal_env(workload)
        assert not any("SASL" in variable for variable in env), name
        if name in KAFKA_CLIENTS:
            assert env["TANDEMETRY_KAFKA__SECURITY_PROTOCOL"] == "PLAINTEXT", name
        if "TANDEMETRY_CLICKHOUSE__HOST" in env:
            assert env["TANDEMETRY_CLICKHOUSE__SECURE"] == "false", name
        if "TANDEMETRY_POSTGRES__HOST" in env:
            assert env["TANDEMETRY_POSTGRES__SSL_MODE"] == "require", name
    assert literal_env(k3d["kafka-topics"])["SECURITY_PROTOCOL"] == "PLAINTEXT"


def test_the_github_app_is_verified_unless_the_demo_stack_opts_out() -> None:
    for values, expected in (((), "true"), (("-f", K3D_VALUES), "false")):
        normalize = workloads(rendered(*values))["normalize"]
        assert literal_env(normalize)["TANDEMETRY_GITHUB__VERIFY_APP"] == expected


def test_each_ca_is_mounted_read_only_where_its_clients_look_and_nowhere_else() -> None:
    for name, workload in workloads(
        rendered(*WITH_CA_SECRETS, *SLACK_REPORT_ON, *REDIS_ON)
    ).items():
        env = literal_env(workload)
        pod = pod_template(workload)["spec"]
        volumes = {volume["name"]: volume for volume in pod["volumes"]}
        mounts = {mount["name"]: mount for mount in container(workload)["volumeMounts"]}
        assert set(volumes) == set(mounts) == {"tmp"} | {f"{s}-ca" for s in STORES_USED[name]}
        for store in STORES_USED[name]:
            ca_file = env[
                "CA_FILE" if name == "kafka-topics" else f"TANDEMETRY_{store.upper()}__CA_FILE"
            ]
            mount = mounts[f"{store}-ca"]
            assert mount["readOnly"] is True, name
            assert ca_file == f"{mount['mountPath']}/ca.crt", name
            secret = volumes[f"{store}-ca"]["secret"]
            assert secret == {
                "secretName": CA_SECRETS[store],
                "items": [{"key": "ca.crt", "path": "ca.crt"}],
            }, name


@pytest.mark.parametrize(
    ("setting", "message"),
    [
        ("kafka.securityProtocol=SSL", "kafka.securityProtocol must be SASL_SSL or PLAINTEXT"),
        ("kafka.saslMechanism=PLAIN", "kafka.saslMechanism must be SCRAM-SHA-512 or"),
        ("clickhouse.secure=false", "clickhouse.caSecret needs clickhouse.secure"),
        ("redis.secure=false", "redis.caSecret needs redis.secure"),
        ("postgres.sslMode=require", "postgres.caSecret needs postgres.sslMode verify-full"),
        ("kafka.securityProtocol=PLAINTEXT", "kafka.caSecret needs kafka.securityProtocol"),
        ("postgres.sslMode=disable", "postgres.sslMode must be verify-full, require or prefer"),
        ("kafka.users.serve.username=", "kafka.users.serve.username is required"),
        ("kafka.users.consume.passwordSecret=null", "kafka.users.consume.passwordSecret is"),
    ],
)
def test_an_unsupported_or_incomplete_transport_fails_the_render(
    setting: str, message: str
) -> None:
    exit_code, output = template(*WITH_CA_SECRETS, *REDIS_ON, "--set", setting)
    assert exit_code != 0
    assert message in output


def test_keda_reads_lag_as_each_workers_own_kafka_user_over_verified_tls() -> None:
    manifests = rendered(*KEDA_ON, *WITH_CA_SECRETS)
    deployments = of_kind(manifests, "Deployment")
    scaled = of_kind(manifests, "ScaledObject")
    authentications = of_kind(manifests, "TriggerAuthentication")
    (usernames,) = [manifest for manifest in manifests if manifest["kind"] == "ConfigMap"]
    assert set(authentications) == set(CONSUMED)
    for name, scaledobject in scaled.items():
        (trigger,) = scaledobject["spec"]["triggers"]
        assert trigger["metadata"]["sasl"] == "scram_sha512"
        assert trigger["metadata"]["tls"] == "enable"
        authentication = authentications[name]
        assert trigger["authenticationRef"] == {"name": authentication["metadata"]["name"]}
        spec = authentication["spec"]
        (username,) = spec["configMapTargetRef"]
        assert username["parameter"] == "username"
        assert username["name"] == usernames["metadata"]["name"]
        env = literal_env(deployments[name])
        assert usernames["data"][username["key"]] == env["TANDEMETRY_KAFKA__SASL_USERNAME"], name
        secrets = {ref["parameter"]: ref for ref in spec["secretTargetRef"]}
        (password,) = [
            v["valueFrom"]["secretKeyRef"]
            for v in container(deployments[name])["env"]
            if v["name"] == SCRAM_ENV
        ]
        assert {"name": secrets["password"]["name"], "key": secrets["password"]["key"]} == password
        assert secrets["ca"] == {"parameter": "ca", "name": CA_SECRETS["kafka"], "key": "ca.crt"}


def test_keda_on_plaintext_kafka_needs_no_credentials() -> None:
    manifests = rendered("-f", K3D_VALUES)
    assert not of_kind(manifests, "TriggerAuthentication")
    assert not [manifest for manifest in manifests if manifest["kind"] == "ConfigMap"]
    for scaledobject in of_kind(manifests, "ScaledObject").values():
        (trigger,) = scaledobject["spec"]["triggers"]
        assert "authenticationRef" not in trigger
        assert not {"sasl", "tls"} & set(trigger["metadata"])


def slack_report(*arguments: str) -> Manifest:
    return of_kind(rendered(*SLACK_REPORT_ON, *arguments), "CronJob")["slack-report"]


def test_the_slack_report_is_off_unless_enabled() -> None:
    assert "slack-report" not in of_kind(rendered(), "CronJob")


def test_the_slack_report_runs_weekly_and_never_twice_at_once() -> None:
    cronjob = slack_report()
    assert container(cronjob)["args"] == ["report", "slack"]
    spec = cronjob["spec"]
    assert (spec["schedule"], spec["timeZone"]) == ("0 8 * * 1", "Etc/UTC")
    assert spec["concurrencyPolicy"] == "Forbid"
    assert spec["startingDeadlineSeconds"] == 86400


def test_the_slack_report_is_retried_only_when_nothing_was_posted() -> None:
    job = slack_report()["spec"]["jobTemplate"]["spec"]
    assert job["podFailurePolicy"]["rules"] == [
        {
            "action": "FailJob",
            "onExitCodes": {
                "containerName": "slack-report",
                "operator": "NotIn",
                "values": [FAILED_EXIT_CODE],
            },
        }
    ]
    assert job["template"]["spec"]["restartPolicy"] == "Never"
    assert job["backoffLimit"] == 3


def test_the_slack_report_reads_the_metrics_api_of_its_own_release() -> None:
    manifests = rendered(*SLACK_REPORT_ON, "--set", "serve.port=9000")
    service = of_kind(manifests, "Service")["serve"]
    env = literal_env(of_kind(manifests, "CronJob")["slack-report"])
    name, port = service["metadata"]["name"], service["spec"]["ports"][0]["port"]
    assert env["TANDEMETRY_REPORT__API_URL"] == f"http://{name}:{port}"


def test_a_long_release_name_still_fits_a_cronjob_name() -> None:
    exit_code, output = helm("template", "r" * 53, CHART, *PEERS, *SLACK_REPORT_ON)
    assert exit_code == 0, output
    cronjobs = [m for m in yaml.safe_load_all(output) if m and m["kind"] == "CronJob"]
    names = {cronjob["metadata"]["name"] for cronjob in cronjobs}
    assert len(names) == 3
    assert all(len(name) <= CRONJOB_NAME_LIMIT for name in names)


@pytest.mark.parametrize("days", ["0", "-1", "forever", "1.5"])
def test_a_retention_that_would_delete_dead_letters_fails_the_render(days: str) -> None:
    exit_code, output = template("--set", f"kafka.topics.deadLetters.retentionDays={days}")
    assert exit_code != 0
    assert "retentionDays must be a whole number of days, at least 1" in output


def test_dead_letters_are_replayed_only_when_a_person_starts_the_job() -> None:
    cronjobs = [
        manifest
        for manifest in rendered("--show-only", "templates/replay.yaml")
        if manifest["kind"] == "CronJob"
    ]
    assert [container(cronjob)["args"] for cronjob in cronjobs] == [
        ["replay-dead-letters", "raw"],
        ["replay-dead-letters", "events"],
    ]
    assert all(cronjob["spec"]["suspend"] is True for cronjob in cronjobs)


def test_the_slack_report_needs_its_secret() -> None:
    exit_code, output = template(*SLACK_REPORT_ON, "--set", "slackReport.existingSecret=")
    assert exit_code != 0
    assert "slackReport.existingSecret is required" in output


def test_serve_limits_in_memory_unless_redis_is_enabled() -> None:
    for values in ((), ("--set", "redis.enabled=false")):
        serve = workloads(rendered(*values))["serve"]
        assert not any(name.startswith("TANDEMETRY_REDIS__") for name in env_names(serve))


def test_several_serve_replicas_need_a_decision_about_redis() -> None:
    replicas = ("--set", "serve.replicas=2")
    exit_code, output = template(*replicas)
    assert exit_code != 0
    assert "serve.replicas above 1 needs redis.enabled" in output
    for decision in (REDIS_ON, ("--set", "redis.enabled=false")):
        assert template(*replicas, *decision)[0] == 0


def test_the_k3d_replicas_share_their_limits_in_redis() -> None:
    serve = workloads(rendered("-f", K3D_VALUES))["serve"]
    assert serve["spec"]["replicas"] == 2
    assert "TANDEMETRY_REDIS__HOST" in env_names(serve)


MONITORING_KINDS = {"PodMonitor", "PrometheusRule"}
MONITORING_ON = (
    *("--set", "monitoring.podMonitor.enabled=true"),
    *("--set", "monitoring.podMonitor.labels.release=pods"),
    *("--set", "monitoring.prometheusRule.enabled=true"),
    *("--set", "monitoring.prometheusRule.labels.release=rules"),
)


def test_the_operator_resources_are_off_unless_enabled(manifests: list[Manifest]) -> None:
    assert not MONITORING_KINDS & {manifest["kind"] for manifest in manifests}


def test_the_prometheus_rule_holds_exactly_the_rules_compose_loads() -> None:
    rule = of_kind(rendered(*MONITORING_ON), "PrometheusRule")["monitoring"]
    (directory,) = (path for path in prometheus_files() if path.is_dir())
    (loaded,) = directory.iterdir()
    assert rule["spec"] == yaml.safe_load(loaded.read_text())
    assert rule["metadata"]["labels"]["release"] == "rules"


def test_the_pod_monitor_scrapes_every_metrics_port_under_the_job_name_the_rules_use() -> None:
    manifests = rendered(*MONITORING_ON)
    monitor = of_kind(manifests, "PodMonitor")["monitoring"]
    assert monitor["metadata"]["labels"]["release"] == "pods"
    spec = monitor["spec"]
    (endpoint,) = spec["podMetricsEndpoints"]
    jobs = {
        labels[spec["jobLabel"]]
        for workload in workloads(manifests).values()
        if (labels := pod_template(workload)["metadata"]["labels"])
        and spec["selector"]["matchLabels"].items() <= labels.items()
        and any(port["name"] == endpoint["port"] for port in container(workload).get("ports", []))
    }
    assert jobs == {"serve", "normalize", "consume", "attribute"}
    rules = json.dumps(of_kind(manifests, "PrometheusRule")["monitoring"]["spec"])
    selected = re.findall(r'job=~\\"([a-z|]+)\\"', rules)
    assert selected
    assert all(set(names.split("|")) == jobs for names in selected)


def test_a_configured_label_replaces_the_one_the_chart_sets() -> None:
    label = r"monitoring.prometheusRule.labels.app\.kubernetes\.io/version=stable"
    _, output = template(*MONITORING_ON, "--set", label, "-s", "templates/monitoring.yaml")
    _, rule = output.split("kind: PrometheusRule")
    assert rule.count("app.kubernetes.io/version:") == 1
    assert "app.kubernetes.io/version: stable" in rule


def test_a_pod_monitor_behind_closed_network_policies_fails_the_render() -> None:
    exit_code, output = template(*MONITORING_ON, "--set-json", "networkPolicy.peers.scrapers=[]")
    assert exit_code != 0
    assert "networkPolicy.peers.scrapers" in output
