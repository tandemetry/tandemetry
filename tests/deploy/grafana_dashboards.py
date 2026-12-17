import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

DASHBOARDS = Path(__file__).parents[2] / "deploy" / "grafana" / "dashboards"
ALL_REPOSITORIES = "'0'"
CLICKHOUSE = "grafana-clickhouse-datasource"
PROMETHEUS = "prometheus"


def dashboards() -> dict[str, dict[str, Any]]:
    """Every provisioned dashboard, by uid."""
    loaded = (json.loads(path.read_text()) for path in sorted(DASHBOARDS.glob("*.json")))
    return {dashboard["uid"]: dashboard for dashboard in loaded}


def data_panels(dashboard: dict[str, Any]) -> list[dict[str, Any]]:
    """The panels that query a data source, without the rows that group them."""
    return [panel for panel in dashboard["panels"] if panel["type"] != "row"]


def dashboards_on(datasource_type: str) -> dict[str, dict[str, Any]]:
    """The provisioned dashboards whose panels read the given data source type, by uid."""
    return {
        uid: dashboard
        for uid, dashboard in dashboards().items()
        if {panel["datasource"]["type"] for panel in data_panels(dashboard)} == {datasource_type}
    }


def panel_queries(dashboard: dict[str, Any]) -> Iterator[tuple[str, str]]:
    """The title and raw SQL of every panel target."""
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            yield panel["title"], target["rawSql"]


def render(sql: str, start: int, end: int, repository: str) -> str:
    """The SQL Grafana sends for a time range in Unix seconds and a `repository` value."""
    rendered = (
        sql.replace("$__fromTime", f"toDateTime({start})")
        .replace("$__toTime", f"toDateTime({end})")
        .replace("${repository:sqlstring}", repository)
    )
    unknown = re.findall(r"\$\S+", rendered)
    assert not unknown, f"macros the tests do not render: {unknown}"
    return rendered
