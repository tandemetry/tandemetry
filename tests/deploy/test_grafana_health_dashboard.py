import re
from pathlib import Path
from typing import Any

import yaml
from prometheus_client import CollectorRegistry

from tandemetry.observability.prometheus import PrometheusMetrics
from tests.deploy.grafana_dashboards import PROMETHEUS, dashboards, dashboards_on, data_panels

UID = "tandemetry-health"
SCRAPE_CONFIG = Path(__file__).parents[2] / "deploy" / "prometheus" / "prometheus.yml"
JOB_FILTER = re.compile(r'job=~"([^"]+)"')
DATASOURCE = {"type": PROMETHEUS, "uid": "prometheus"}
METRIC_NAME = re.compile(r"\b(?:tandemetry|process)_[a-z_]+\b")
PROCESS_SAMPLES = {"process_resident_memory_bytes", "process_cpu_seconds_total"}
SAMPLE_SUFFIXES = {
    "counter": ("_total",),
    "gauge": ("",),
    "histogram": ("_bucket", "_count", "_sum"),
}


def health() -> dict[str, Any]:
    return dashboards()[UID]


def expressions() -> list[tuple[str, str]]:
    return [
        (panel["title"], target["expr"])
        for panel in data_panels(health())
        for target in panel["targets"]
    ]


def registered_families() -> dict[str, str]:
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    return {family.name: family.type for family in registry.collect()}


def sample_names() -> set[str]:
    registered = {
        name + suffix
        for name, kind in registered_families().items()
        if name.startswith("tandemetry_")
        for suffix in SAMPLE_SUFFIXES[kind]
    }
    return registered | PROCESS_SAMPLES


def test_the_health_view_reads_only_prometheus() -> None:
    assert set(dashboards_on(PROMETHEUS)) == {UID}
    for panel in data_panels(health()):
        assert panel["datasource"] == DATASOURCE, panel["title"]


def test_shares_span_zero_to_one_hundred_percent_and_everything_starts_at_zero() -> None:
    for panel in data_panels(health()):
        defaults = panel["fieldConfig"]["defaults"]
        expected = {"min": 0, "max": 1} if defaults["unit"] == "percentunit" else {"min": 0}
        assert {key: defaults[key] for key in ("min", "max") if key in defaults} == expected


def test_every_queried_metric_is_one_the_services_register() -> None:
    known = sample_names()
    for title, expr in expressions():
        assert set(METRIC_NAME.findall(expr)) <= known, title


def test_every_tandemetry_metric_has_a_panel() -> None:
    queried = {name for _, expr in expressions() for name in METRIC_NAME.findall(expr)}
    for family, kind in registered_families().items():
        if family.startswith("tandemetry_"):
            samples = {family + suffix for suffix in SAMPLE_SUFFIXES[kind]}
            assert samples & queried, family


def test_panels_do_not_overlap() -> None:
    cells: set[tuple[int, int]] = set()
    for panel in health()["panels"]:
        grid = panel["gridPos"]
        covered = {
            (x, y)
            for x in range(grid["x"], grid["x"] + grid["w"])
            for y in range(grid["y"], grid["y"] + grid["h"])
        }
        assert not covered & cells, panel["title"]
        assert grid["x"] + grid["w"] <= 24, panel["title"]
        cells |= covered


def test_worker_filters_name_exactly_the_scraped_jobs() -> None:
    scraped = {
        job["job_name"] for job in yaml.safe_load(SCRAPE_CONFIG.read_text())["scrape_configs"]
    }
    filters = [match for _, expr in expressions() for match in JOB_FILTER.findall(expr)]
    assert filters
    for alternatives in filters:
        assert set(alternatives.split("|")) == scraped


def test_every_share_divides_only_by_a_nonzero_total() -> None:
    for title, expr in expressions():
        if " / " in expr:
            assert expr.count(" / ") == expr.count(") > 0)"), title
