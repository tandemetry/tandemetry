import json
from typing import Any

import pytest
import yaml

from tests.deploy.helm_tools import (
    CHART,
    DEPLOY,
    REDIS_ON,
    RELEASE,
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

pytestmark = pytest.mark.integration

K3D_VALUES = "k3d/values.yaml"
CI_PEERS = yaml.safe_load((DEPLOY / "helm" / "ci-values.yaml").read_text())["networkPolicy"][
    "peers"
]
HOOKS = {"migrate", "kafka-topics"}
UNTRACED = HOOKS | {"replay"}
CONFIGURED_BY = {
    "kafka": ("TANDEMETRY_KAFKA__BOOTSTRAP_SERVERS", "BOOTSTRAP_SERVERS"),
    "clickhouse": ("TANDEMETRY_CLICKHOUSE__HOST",),
    "postgres": ("TANDEMETRY_POSTGRES__HOST",),
    "redis": ("TANDEMETRY_REDIS__HOST",),
    "github": ("TANDEMETRY_GITHUB__API_URL",),
}
GITHUB_PORT = 443
OTLP_PEER = [{"ipBlock": {"cidr": "10.1.0.0/16"}}]
WITH_OTLP_PEER = ("--set-json", f"networkPolicy.peers.otlp={json.dumps(OTLP_PEER)}")
INGRESS_ON = (
    "--set",
    "edge.ingress.enabled=true",
    "--set",
    "edge.ingress.className=nginx",
    "--set",
    "edge.ingress.host=tandemetry.example.com",
    "--set",
    "edge.ingress.tlsSecret=tandemetry-tls",
)


def policies(manifests: list[Manifest]) -> dict[str, Manifest]:
    return {
        manifest["metadata"]["labels"].get("app.kubernetes.io/component", "default-deny"): manifest
        for manifest in manifests
        if manifest["kind"] == "NetworkPolicy"
    }


def pod_labels(manifests: list[Manifest]) -> dict[str, dict[str, str]]:
    return {
        name: pod_template(workload)["metadata"]["labels"]
        for name, workload in workloads(manifests).items()
    }


def selects(policy: Manifest, labels: dict[str, str]) -> bool:
    wanted: dict[str, str] = policy["spec"]["podSelector"]["matchLabels"]
    return wanted.items() <= labels.items()


def tcp_ports(rule: dict[str, Any]) -> list[int]:
    assert {port["protocol"] for port in rule["ports"]} == {"TCP"}
    return [port["port"] for port in rule["ports"]]


def egress(policy: Manifest) -> list[dict[str, Any]]:
    rules: list[dict[str, Any]] = policy["spec"]["egress"]
    return rules


@pytest.fixture(scope="module")
def manifests() -> list[Manifest]:
    return rendered(*REDIS_ON)


def test_every_release_pod_starts_from_deny_all(manifests: list[Manifest]) -> None:
    deny = policies(manifests)["default-deny"]
    assert deny["spec"]["policyTypes"] == ["Ingress", "Egress"]
    assert not deny["spec"].get("ingress") and not deny["spec"].get("egress")
    for name, labels in pod_labels(manifests).items():
        assert selects(deny, labels), name


def test_each_pod_may_reach_only_dns_and_its_stores_on_their_ports(
    manifests: list[Manifest],
) -> None:
    by_component = policies(manifests)
    chart = chart_values()
    peers = CI_PEERS | {"github": chart["networkPolicy"]["github"]}
    ports = {
        "kafka": [int(chart["kafka"]["bootstrapServers"].rsplit(":", 1)[1])],
        "clickhouse": [chart["clickhouse"]["port"]],
        "postgres": [chart["postgres"]["port"]],
        "redis": [chart["redis"]["port"]],
        "github": [GITHUB_PORT],
    }
    for name, labels in pod_labels(manifests).items():
        policy = by_component[name]
        assert selects(policy, labels), name
        assert policy["spec"]["policyTypes"] == ["Ingress", "Egress"], name
        dns, *stores = egress(policy)
        assert {(port["protocol"], port["port"]) for port in dns["ports"]} == {
            ("UDP", 53),
            ("TCP", 53),
        }
        env = {variable["name"] for variable in container(workloads(manifests)[name])["env"]}
        used = [store for store, names in CONFIGURED_BY.items() if env & set(names)]
        assert sorted((json.dumps(rule["to"]), tcp_ports(rule)) for rule in stores) == sorted(
            (json.dumps(peers[store]), ports[store]) for store in used
        ), name


def test_github_is_any_public_address_on_443_for_normalize_only(manifests: list[Manifest]) -> None:
    _, *stores = egress(policies(manifests)["normalize"])
    (github,) = [rule for rule in stores if 443 in tcp_ports(rule)]
    (block,) = github["to"]
    assert block["ipBlock"]["cidr"] == "0.0.0.0/0"
    assert {"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} <= set(block["ipBlock"]["except"])


def test_only_serve_accepts_the_edge_and_scrapers_reach_only_the_metrics_port(
    manifests: list[Manifest],
) -> None:
    by_component = policies(manifests)
    deployments = of_kind(manifests, "Deployment")
    for name in pod_labels(manifests):
        rules = by_component[name]["spec"].get("ingress") or []
        expected = []
        if name == "serve":
            expected.append((CI_PEERS["edge"], [8000]))
        if name in deployments:
            port = next(p for p in container(deployments[name])["ports"] if p["name"] == "metrics")
            expected.append((CI_PEERS["scrapers"], [port["containerPort"]]))
        assert [(rule["from"], tcp_ports(rule)) for rule in rules] == expected, name


def test_an_empty_peer_list_allows_nothing_rather_than_everything() -> None:
    nobody = rendered(
        "--set-json",
        "networkPolicy.peers.edge=[]",
        "--set-json",
        "networkPolicy.peers.scrapers=[]",
        "--set",
        "observability.otlpEndpoint=http://collector:4318",
    )
    for name, policy in policies(nobody).items():
        assert not policy["spec"].get("ingress"), name
        for rule in egress(policy) if name != "default-deny" else []:
            assert rule["to"], name


@pytest.mark.parametrize(
    ("endpoint", "port"),
    [
        ("http://collector.obs:4318", 4318),
        ("https://collector.obs", 443),
        ("http://c", 80),
        ("http://[fd00::1]", 80),
        ("http://[fd00::1]:4318", 4318),
    ],
)
def test_traced_pods_reach_the_collector_on_the_endpoint_port(endpoint: str, port: int) -> None:
    by_component = policies(
        rendered("--set", f"observability.otlpEndpoint={endpoint}", *WITH_OTLP_PEER)
    )
    for name, policy in by_component.items():
        if name == "default-deny":
            continue
        reaches = [rule for rule in egress(policy) if rule["to"] == OTLP_PEER]
        if name in UNTRACED:
            assert not reaches, name
        else:
            assert [tcp_ports(rule) for rule in reaches] == [[port]], name


def test_kafka_egress_opens_every_bootstrap_port() -> None:
    by_component = policies(rendered("--set", "kafka.bootstrapServers=a:9093\\,b:9094\\,c:9093"))
    (kafka,) = [rule for rule in egress(by_component["consume"]) if rule["to"] == CI_PEERS["kafka"]]
    assert tcp_ports(kafka) == [9093, 9094]


def test_hook_jobs_are_fenced_before_they_run_and_the_fence_outlives_them(
    manifests: list[Manifest],
) -> None:
    by_component = policies(manifests)
    jobs = of_kind(manifests, "Job")
    first_job = min(
        int(job["metadata"]["annotations"]["helm.sh/hook-weight"]) for job in jobs.values()
    )
    for name in HOOKS:
        notes = by_component[name]["metadata"]["annotations"]
        assert notes["helm.sh/hook"] == jobs[name]["metadata"]["annotations"]["helm.sh/hook"]
        assert int(notes["helm.sh/hook-weight"]) < first_job
        assert notes["helm.sh/hook-delete-policy"] == "before-hook-creation"
    for name, policy in by_component.items():
        if name not in HOOKS:
            assert "annotations" not in policy["metadata"], name


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (("--set", "networkPolicy.peers.kafka=null"), "networkPolicy.peers.kafka is required"),
        (("--set-json", "networkPolicy.peers.postgres=[]"), "networkPolicy.peers.postgres is"),
        (("--set", "networkPolicy.peers.edge=null"), "networkPolicy.peers.edge is required"),
        (
            (
                "--set",
                "networkPolicy.peers.otlp=null",
                "--set",
                "observability.otlpEndpoint=http://c",
            ),
            "networkPolicy.peers.otlp is required",
        ),
        ((*REDIS_ON, "--set", "networkPolicy.peers.redis=null"), "networkPolicy.peers.redis is"),
        (("--set-json", "networkPolicy.dns=[]"), "networkPolicy.dns is required"),
        (("--set", "kafka.bootstrapServers=kafka"), '"kafka" needs host:port'),
        (("--set", "kafka.bootstrapServers=a:9092\\,"), '"" needs host:port'),
    ],
)
def test_an_unusable_peer_or_port_fails_the_render_by_name(
    arguments: tuple[str, ...], message: str
) -> None:
    exit_code, output = template(*arguments)
    assert exit_code != 0
    assert message in output


def test_without_values_the_chart_asks_for_the_store_peers() -> None:
    exit_code, output = helm("template", RELEASE, CHART)
    assert exit_code != 0
    assert "networkPolicy.peers.kafka is required" in output


def test_policies_can_be_left_to_the_platform() -> None:
    exit_code, output = helm("template", RELEASE, CHART, "--set", "networkPolicy.enabled=false")
    assert exit_code == 0, output
    assert "kind: NetworkPolicy" not in output


def test_by_default_nothing_is_exposed_outside_the_cluster(manifests: list[Manifest]) -> None:
    assert not {"HTTPRoute", "Ingress"} & {manifest["kind"] for manifest in manifests}


def test_the_route_exposes_only_the_webhook_and_the_api_of_serve() -> None:
    manifests = rendered("-f", K3D_VALUES)
    (route,) = of_kind(manifests, "HTTPRoute").values()
    service = of_kind(manifests, "Service")["serve"]
    (rule,) = route["spec"]["rules"]
    assert [match["path"] for match in rule["matches"]] == [
        {"type": "Exact", "value": "/webhooks/github"},
        {"type": "PathPrefix", "value": "/api/v1"},
    ]
    assert rule["backendRefs"] == [
        {"name": service["metadata"]["name"], "port": service["spec"]["ports"][0]["port"]}
    ]
    assert route["spec"]["parentRefs"] == [
        {"name": "traefik-gateway", "namespace": "kube-system", "sectionName": "web"}
    ]


def test_the_ingress_serves_the_same_two_paths_over_tls_only() -> None:
    manifests = rendered(*INGRESS_ON)
    (ingress,) = of_kind(manifests, "Ingress").values()
    spec = ingress["spec"]
    assert spec["tls"] == [{"hosts": ["tandemetry.example.com"], "secretName": "tandemetry-tls"}]
    (rule,) = spec["rules"]
    assert rule["host"] == "tandemetry.example.com"
    assert [(path["path"], path["pathType"]) for path in rule["http"]["paths"]] == [
        ("/webhooks/github", "Exact"),
        ("/api/v1", "Prefix"),
    ]


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (("--set", "edge.ingress.tlsSecret="), "edge.ingress.tlsSecret is required"),
        (
            ("--set", "edge.httpRoute.enabled=true"),
            "edge.httpRoute and edge.ingress are alternatives",
        ),
    ],
)
def test_an_incomplete_or_ambiguous_edge_fails_the_render(
    arguments: tuple[str, ...], message: str
) -> None:
    exit_code, output = template(*INGRESS_ON, *arguments)
    assert exit_code != 0
    assert message in output


def test_a_route_without_a_gateway_fails_the_render() -> None:
    exit_code, output = template("--set", "edge.httpRoute.enabled=true")
    assert exit_code != 0
    assert "edge.httpRoute.parentRefs is required" in output


def test_k3d_store_peers_select_the_k3d_store_pods() -> None:
    stores = {
        document["metadata"]["name"]: document
        for document in yaml.safe_load_all((DEPLOY / "k3d" / "infrastructure.yaml").read_text())
        if document["kind"] in ("StatefulSet", "Deployment")
    }
    peers = yaml.safe_load((DEPLOY / K3D_VALUES).read_text())["networkPolicy"]["peers"]
    for name, store in stores.items():
        (peer,) = peers[name]
        namespace = peer["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"]
        assert namespace == store["metadata"]["namespace"], name
        labels = store["spec"]["template"]["metadata"]["labels"]
        assert peer["podSelector"]["matchLabels"].items() <= labels.items(), name


def selected_by(peer: list[dict[str, Any]], labels: dict[str, str]) -> bool:
    (only,) = peer
    assert set(only) == {"podSelector"}
    wanted: dict[str, str] = only["podSelector"]["matchLabels"]
    return wanted.items() <= labels.items()


def test_the_slack_report_reaches_only_serve_and_public_addresses_on_443() -> None:
    manifests = rendered(*SLACK_REPORT_ON)
    pods, by_component = pod_labels(manifests), policies(manifests)
    report = by_component["slack-report"]
    assert [name for name, labels in pods.items() if selects(report, labels)] == ["slack-report"]
    assert "ingress" not in report["spec"]
    _, serve, slack = egress(report)
    assert [name for name, labels in pods.items() if selected_by(serve["to"], labels)] == ["serve"]
    assert tcp_ports(serve) == [chart_values()["serve"]["port"]]
    assert slack["to"] == chart_values()["networkPolicy"]["slack"]
    assert tcp_ports(slack) == [443]
    (block,) = slack["to"]
    private = {"10.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16"}
    assert private <= set(block["ipBlock"]["except"])


def test_serve_accepts_the_slack_report_on_its_api_port_only() -> None:
    manifests = rendered(*SLACK_REPORT_ON)
    pods = pod_labels(manifests)
    _, report, _ = policies(manifests)["serve"]["spec"]["ingress"]
    admitted = [name for name, labels in pods.items() if selected_by(report["from"], labels)]
    assert admitted == ["slack-report"]
    assert tcp_ports(report) == [8000]


def test_the_slack_report_without_addresses_fails_the_render() -> None:
    exit_code, output = template(*SLACK_REPORT_ON, "--set-json", "networkPolicy.slack=[]")
    assert exit_code != 0
    assert "networkPolicy.slack is required" in output
