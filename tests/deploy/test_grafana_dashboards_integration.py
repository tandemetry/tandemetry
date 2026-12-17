import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.payloads import PullRequestAction
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tests.deploy.grafana_dashboards import (
    ALL_REPOSITORIES,
    CLICKHOUSE,
    dashboards_on,
    panel_queries,
    render,
)
from tests.storage.metrics_events import HUMAN, REPO, REPO_ID, agent, merged, pull_request, store

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
RANGE_START = int(datetime(2026, 5, 20, tzinfo=UTC).timestamp())
RANGE_END = int(datetime(2026, 7, 1, tzinfo=UTC).timestamp())
ONE_REPOSITORY = f"'{REPO_ID}'"
SEEDED_TABLES = ("events", "pull_request_attributions")
EVENTS = [
    pull_request(1, PullRequestAction.OPENED, OPENED_AT),
    *merged(1, OPENED_AT + timedelta(days=1), ["a.py"]),
    pull_request(2, PullRequestAction.OPENED, OPENED_AT),
    *merged(2, OPENED_AT + timedelta(days=2), ["b.py"]),
    pull_request(3, PullRequestAction.OPENED, OPENED_AT),
    pull_request(3, PullRequestAction.CLOSED, OPENED_AT + timedelta(days=3)),
]
ATTRIBUTIONS = [
    [
        AttributedPullRequest(REPO_ID, REPO, 1, agent("Claude Code"), OPENED_AT),
        AttributedPullRequest(REPO_ID, REPO, 2, HUMAN, OPENED_AT),
        AttributedPullRequest(
            REPO_ID, REPO, 3, agent("Copilot", AttributionLabel.MIXED), OPENED_AT
        ),
    ]
]
PANELS = [
    pytest.param(sql, id=f"{uid}: {title}")
    for uid, dashboard in dashboards_on(CLICKHOUSE).items()
    for title, sql in panel_queries(dashboard)
]
VARIABLE_QUERY = next(iter(dashboards_on(CLICKHOUSE).values()))["templating"]["list"][0]["query"]


async def truncate(admin: ClickHouseSettings) -> None:
    async with clickhouse_client(admin) as client:
        for table in SEEDED_TABLES:
            await client.command(f"TRUNCATE TABLE {table}")


async def rows_and_types(settings: ClickHouseSettings, sql: str) -> tuple[list[Any], list[str]]:
    async with clickhouse_client(settings) as client:
        result = await client.query(sql)
        return list(result.result_rows), [kind.name for kind in result.column_types]


@pytest.fixture
def grafana(
    clickhouse_server: ClickHouseSettings, clickhouse_grafana_settings: ClickHouseSettings
) -> Iterator[ClickHouseSettings]:
    try:
        asyncio.run(store(clickhouse_server, EVENTS, ATTRIBUTIONS))
        yield clickhouse_grafana_settings
    finally:
        asyncio.run(truncate(clickhouse_server))


@pytest.mark.parametrize("sql", PANELS)
def test_all_repositories_equals_the_only_repository(grafana: ClickHouseSettings, sql: str) -> None:
    every, _ = asyncio.run(
        rows_and_types(grafana, render(sql, RANGE_START, RANGE_END, ALL_REPOSITORIES))
    )
    one, _ = asyncio.run(
        rows_and_types(grafana, render(sql, RANGE_START, RANGE_END, ONE_REPOSITORY))
    )
    assert every
    assert every == one


@pytest.mark.parametrize("sql", PANELS)
def test_panels_return_time_label_and_value_columns(grafana: ClickHouseSettings, sql: str) -> None:
    _, types = asyncio.run(
        rows_and_types(grafana, render(sql, RANGE_START, RANGE_END, ALL_REPOSITORIES))
    )
    time, label, value = types
    assert time == "Date"
    assert label in {"String", "LowCardinality(String)"}
    assert value.removeprefix("Nullable(").startswith(("Float", "UInt"))


def test_the_repository_variable_lists_repositories_by_id(grafana: ClickHouseSettings) -> None:
    rows, _ = asyncio.run(rows_and_types(grafana, VARIABLE_QUERY))
    assert rows == [(str(REPO_ID), REPO)]
