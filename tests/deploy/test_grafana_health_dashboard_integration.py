import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from testcontainers.core.container import DockerContainer

from tests.deploy.grafana_dashboards import PROMETHEUS, dashboards, dashboards_on, data_panels
from tests.deploy.prometheus_tools import MOUNTED, prometheus_image, promtool

pytestmark = pytest.mark.integration

PORT = 9090
READY_TIMEOUT_S = 30.0
READABLE_BY_ANY_USER = 0o755
GRAFANA_MACROS = {"$__rate_interval": "1m"}
EXPRESSIONS = [
    pytest.param(target["expr"], id=panel["title"])
    for dashboard in dashboards_on(PROMETHEUS).values()
    for panel in data_panels(dashboard)
    for target in panel["targets"]
]


def rendered(expr: str) -> str:
    for macro, value in GRAFANA_MACROS.items():
        expr = expr.replace(macro, value)
    assert "$" not in expr.replace("${1}", ""), f"a macro the test does not render: {expr}"
    return expr


@pytest.fixture(scope="module")
def prometheus() -> Iterator[str]:
    with DockerContainer(prometheus_image()).with_exposed_ports(PORT) as container:
        url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(PORT)}"
        deadline = time.monotonic() + READY_TIMEOUT_S
        while True:
            try:
                if httpx.get(f"{url}/-/ready").status_code == httpx.codes.OK:
                    break
            except httpx.TransportError:
                pass
            assert time.monotonic() < deadline, "Prometheus did not become ready"
            time.sleep(0.2)
        yield url


@pytest.mark.parametrize("expr", EXPRESSIONS)
def test_prometheus_parses_every_panel_query(prometheus: str, expr: str) -> None:
    response = httpx.get(f"{prometheus}/api/v1/query", params={"query": rendered(expr)})
    assert response.json()["status"] == "success", response.text


def panel_expr(title: str) -> str:
    [expr] = [
        target["expr"]
        for panel in data_panels(dashboards()["tandemetry-health"])
        if panel["title"] == title
        for target in panel["targets"]
    ]
    return rendered(expr)


def counter(name: str, labels: str, values: str) -> dict[str, str]:
    return {"series": f"{name}{{{labels}}}", "values": values}


RECORDS = "tandemetry_consumer_records_total"
REQUESTS = "tandemetry_http_requests_total"
ROUTE = 'job="serve",method="GET",route="/api/v1/metrics/cohorts"'


def share_tests() -> dict[str, Any]:
    idle = [
        counter(RECORDS, 'job="consume",outcome="accepted"', "5x40"),
        counter(RECORDS, 'job="consume",outcome="rejected"', "1x40"),
        counter(REQUESTS, f'{ROUTE},status="200"', "3x40"),
    ]
    busy = [
        counter(RECORDS, 'job="consume",outcome="accepted"', "0+30x40"),
        counter(RECORDS, 'job="consume",outcome="rejected"', "0+10x40"),
        counter(REQUESTS, f'{ROUTE},status="200"', "0+90x40"),
        counter(REQUESTS, f'{ROUTE},status="503"', "0+10x40"),
    ]
    rejected, errors = panel_expr("Rejected share"), panel_expr("API 5xx share")
    return {
        "rule_files": [],
        "tests": [
            scenario(idle, [(rejected, []), (errors, [("{}", 0.0)])]),
            scenario(busy, [(rejected, [('{job="consume"}', 0.25)]), (errors, [("{}", 0.1)])]),
        ],
    }


def scenario(
    series: list[dict[str, str]], checks: list[tuple[str, list[tuple[str, float]]]]
) -> dict[str, Any]:
    return {
        "interval": "15s",
        "input_series": series,
        "promql_expr_test": [
            {
                "expr": expr,
                "eval_time": "10m",
                "exp_samples": [{"labels": labels, "value": value} for labels, value in samples],
            }
            for expr, samples in checks
        ],
    }


def test_shares_are_empty_or_zero_when_idle_never_nan(tmp_path: Path) -> None:
    test_file = tmp_path / "shares.test.yml"
    test_file.write_text(yaml.safe_dump(share_tests()))
    tmp_path.chmod(READABLE_BY_ANY_USER)
    test_file.chmod(READABLE_BY_ANY_USER)
    exit_code, output = promtool({tmp_path: MOUNTED}, "test rules shares.test.yml")
    assert exit_code == 0, output
