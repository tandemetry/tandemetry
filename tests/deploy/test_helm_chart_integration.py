import json
from ipaddress import ip_address
from typing import Any

import pytest
from pydantic import BaseModel

from tandemetry.cli import commands
from tandemetry.cli.base import MetricsExposingCommand
from tandemetry.settings import ENV_NESTED_DELIMITER, ENV_PREFIX, Settings
from tests.deploy.helm_tools import CHART, RELEASE, chart_values, helm, rendered

pytestmark = pytest.mark.integration

K3D_VALUES = "k3d/values.yaml"
HOOKS = "pre-install,pre-upgrade"
SECRET_ENV = {
    "serve": {
        "TANDEMETRY_GITHUB__WEBHOOK_SECRET",
        "TANDEMETRY_CLICKHOUSE__PASSWORD",
        "TANDEMETRY_POSTGRES__PASSWORD",
    },
    "normalize": {"TANDEMETRY_GITHUB__CLIENT_ID", "TANDEMETRY_GITHUB__PRIVATE_KEY"},
    "consume": {"TANDEMETRY_CLICKHOUSE__PASSWORD"},
    "attribute": {"TANDEMETRY_CLICKHOUSE__PASSWORD"},
    "migrate": {"TANDEMETRY_CLICKHOUSE__PASSWORD", "TANDEMETRY_POSTGRES__PASSWORD"},
}
SECRET_WORDS = ("PASSWORD", "SECRET", "PRIVATE_KEY", "CLIENT_ID")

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

Manifest = dict[str, Any]


@pytest.fixture(scope="module")
def manifests() -> list[Manifest]:
    return rendered()


def of_kind(manifests: list[Manifest], kind: str) -> dict[str, Manifest]:
    return {
        manifest["metadata"]["labels"]["app.kubernetes.io/component"]: manifest
        for manifest in manifests
        if manifest["kind"] == kind
    }


def container(manifest: Manifest) -> dict[str, Any]:
    (only,) = manifest["spec"]["template"]["spec"]["containers"]
    result: dict[str, Any] = only
    return result


def env_names(manifest: Manifest) -> set[str]:
    return {variable["name"] for variable in container(manifest).get("env", [])}


def workloads(manifests: list[Manifest]) -> dict[str, Manifest]:
    return of_kind(manifests, "Deployment") | of_kind(manifests, "Job")


@pytest.mark.parametrize("values", [(), ("-f", K3D_VALUES)])
def test_the_chart_lints_strictly(values: tuple[str, ...]) -> None:
    exit_code, output = helm("lint", "--strict", CHART, *values)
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
        assert workload["spec"]["template"]["spec"]["automountServiceAccountToken"] is False, name
        resources = container(workload)["resources"]
        assert {"cpu", "memory"} <= set(resources["requests"]), name
        assert {"cpu", "memory"} <= set(resources["limits"]), name
    for name, deployment in of_kind(manifests, "Deployment").items():
        probed = container(deployment)
        assert probed["livenessProbe"]["httpGet"] == probed["readinessProbe"]["httpGet"], name


@pytest.mark.parametrize("values", [(), ("-f", K3D_VALUES), KEDA_ON])
def test_every_pod_meets_pod_security_restricted_with_only_tmp_writable(
    values: tuple[str, ...],
) -> None:
    chart = chart_values()
    users = {"kafka-topics": chart["kafka"]["topics"]["runAsUser"]}
    for name, workload in workloads(rendered(*values)).items():
        pod = workload["spec"]["template"]["spec"]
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
        if name == "kafka-topics":
            assert not any(word in env for env in env_names(workload) for word in SECRET_WORDS)
            continue
        variables = container(workload)["env"]
        referenced = {variable["name"] for variable in variables if "valueFrom" in variable}
        assert referenced == SECRET_ENV[name], name
        for variable in variables:
            if any(word in variable["name"] for word in SECRET_WORDS):
                assert "value" not in variable, variable["name"]


DATABASE_USERS = {
    "migrate": {"clickhouse": "migrate", "postgres": "migrate"},
    "serve": {"clickhouse": "serve", "postgres": "serve"},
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


@pytest.mark.parametrize("store", ["clickhouse", "postgres"])
def test_a_missing_database_user_fails_the_render_by_name(store: str) -> None:
    exit_code, output = helm("template", RELEASE, CHART, "--set", f"{store}.users.serve=null")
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
    exit_code, output = helm(
        "template", RELEASE, CHART, "--set", "serve.env.TANDEMETRY_API__PORT=9000"
    )
    assert exit_code != 0
    assert "TANDEMETRY_API__PORT is set by the chart" in output


def test_every_container_sets_each_variable_once(manifests: list[Manifest]) -> None:
    for name, workload in workloads(manifests).items():
        names = [variable["name"] for variable in container(workload).get("env", [])]
        assert len(names) == len(set(names)), name


def test_every_rendered_value_is_one_the_service_accepts(
    manifests: list[Manifest], monkeypatch: pytest.MonkeyPatch
) -> None:
    for workload in workloads(manifests).values():
        literal = {
            variable["name"]: variable["value"]
            for variable in container(workload).get("env", [])
            if variable["name"].startswith(ENV_PREFIX) and "value" in variable
        }
        with monkeypatch.context() as patched:
            for variable, value in literal.items():
                patched.setenv(variable, value)
            Settings()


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
    exit_code, output = helm("template", RELEASE, CHART, *KEDA_ON, "--set", setting)
    assert exit_code != 0
    assert message in output
