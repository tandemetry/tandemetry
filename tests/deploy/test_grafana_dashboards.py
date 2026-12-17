import json
import re
from pathlib import Path
from typing import Any

import pytest

from tests.deploy.grafana_dashboards import (
    CLICKHOUSE,
    DASHBOARDS,
    dashboards,
    dashboards_on,
    panel_queries,
)

DATASOURCE = {"type": CLICKHOUSE, "uid": "clickhouse"}
HEALTH = {"tandemetry-health": "Tandemetry health"}
METRIC_VIEWS = {"weekly_metrics", "weekly_outcomes"}
SHARED_METRICS = {
    "pr_share",
    "merge_rate",
    "ci_failure_rate",
    "revert_rate",
    "rework_rate",
    "median_hours_to_first_review",
    "median_hours_to_merge",
}
BREAKDOWNS = {
    "agents-vs-humans": ("Agents vs humans", "cohort", SHARED_METRICS),
    "agent-comparison": ("Agent comparison", "agent", SHARED_METRICS | {"autonomy"}),
}
REPOSITORY_FILTER = (
    "AND repo_id = toUInt64(${repository:sqlstring}) "
    "AND scope = if(repo_id = 0, 'all', 'repository') "
    "AND week >= toStartOfWeek($__fromTime, 1) AND week <= toDate($__toTime) "
)
DEVELOPER_FIELDS = re.compile(r"\b(author|login|actor|user|sender|reviewer)", re.IGNORECASE)
SELECTED_METRIC = re.compile(r"^SELECT week, [^,]+, (\w+) FROM")


def dashboard(uid: str) -> dict[str, Any]:
    return dashboards()[uid]


def test_the_provisioned_dashboards_are_the_two_comparisons_and_the_health_view() -> None:
    titles = {uid: each["title"] for uid, each in dashboards().items()}
    assert len(titles) == len(list(DASHBOARDS.glob("*.json")))
    assert titles == {uid: title for uid, (title, _, _) in BREAKDOWNS.items()} | HEALTH


def test_the_comparisons_read_clickhouse() -> None:
    assert set(dashboards_on(CLICKHOUSE)) == set(BREAKDOWNS)


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_panels_query_clickhouse_as_raw_sql_time_series(uid: str) -> None:
    for panel in dashboard(uid)["panels"]:
        assert panel["datasource"] == DATASOURCE
        assert [(t["editorType"], t["format"]) for t in panel["targets"]] == [("sql", 0)]


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_rate_axes_span_zero_to_one_hundred_percent_and_hours_start_at_zero(uid: str) -> None:
    for panel in dashboard(uid)["panels"]:
        defaults = panel["fieldConfig"]["defaults"]
        expected = {"min": 0, "max": 1} if defaults["unit"] == "percentunit" else {"min": 0}
        assert {key: defaults[key] for key in ("min", "max") if key in defaults} == expected


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_panels_read_only_the_metric_views_and_never_aggregate(uid: str) -> None:
    for title, sql in panel_queries(dashboard(uid)):
        assert set(re.findall(r"\bFROM (\w+)", sql)) <= METRIC_VIEWS, title
        assert not re.search(r"\bJOIN\b|\b(sum|avg|count)\(", sql, re.IGNORECASE), title


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_panels_filter_one_breakdown_and_one_scope(uid: str) -> None:
    _, breakdown, _ = BREAKDOWNS[uid]
    for title, sql in panel_queries(dashboard(uid)):
        assert f"WHERE breakdown = '{breakdown}' {REPOSITORY_FILTER}" in sql, title
        assert sql.endswith(f"ORDER BY week, {breakdown}"), title


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_panels_cover_the_metrics_of_their_breakdown(uid: str) -> None:
    _, _, metrics = BREAKDOWNS[uid]
    selected = [SELECTED_METRIC.match(sql) for _, sql in panel_queries(dashboard(uid))]
    assert all(selected)
    assert sorted(match.group(1) for match in selected if match) == sorted(metrics)


@pytest.mark.parametrize("uid", BREAKDOWNS)
def test_repository_is_the_only_variable_and_all_reads_the_all_scope(uid: str) -> None:
    (variable,) = dashboard(uid)["templating"]["list"]
    assert variable["name"] == "repository"
    assert variable["datasource"] == DATASOURCE
    assert (variable["includeAll"], variable["allValue"]) == (True, "0")
    assert "FROM weekly_metrics WHERE scope = 'repository'" in variable["query"]


@pytest.mark.parametrize("path", sorted(DASHBOARDS.glob("*.json")), ids=lambda path: path.name)
def test_no_dashboard_mentions_individual_developers(path: Path) -> None:
    assert not DEVELOPER_FIELDS.search(json.dumps(json.loads(path.read_text())))
