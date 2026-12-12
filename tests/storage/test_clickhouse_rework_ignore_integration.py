import asyncio
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import PullRequestAction
from tandemetry.metrics.rework import ReworkIgnoreList
from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import (
    ClickHouseEventStore,
    ClickHouseMigrator,
    clickhouse_client,
)
from tandemetry.storage.clickhouse_attribution import ClickHouseAttributionStore
from tests.storage.metrics_events import (
    BUILT_IN_REWORK,
    HUMAN,
    REPO,
    REPO_ID,
    merged,
    pull_request,
    query_view,
)

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)


def change(number: int, days: float, *paths: str) -> list[Event]:
    opened = pull_request(number, PullRequestAction.OPENED, OPENED_AT)
    return [opened, *merged(number, OPENED_AT + timedelta(days=days), paths)]


EVENTS = [
    *change(1, 1, "uv.lock", "a.py"),
    *change(2, 3, "uv.lock"),
    *change(3, 1, "web/package-lock.json", "b.py"),
    *change(4, 3, "web/package-lock.json"),
    *change(5, 1, "uv.lock", "c.py"),
    *change(6, 3, "uv.lock", "c.py"),
    *change(7, 1, "gen/x.py"),
    *change(8, 3, "gen/x.py"),
]
ATTRIBUTIONS = [[AttributedPullRequest(REPO_ID, REPO, n, HUMAN, OPENED_AT) for n in range(1, 9)]]


async def reworked(settings: ClickHouseSettings, rework: ReworkSettings) -> list[int]:
    rows = await query_view(settings, "pull_request_outcomes", EVENTS, ATTRIBUTIONS, rework)
    return [row["pull_request"] for row in rows if row["reworked_at"] is not None]


def test_built_in_paths_do_not_count_as_rework(clickhouse_settings: ClickHouseSettings) -> None:
    assert asyncio.run(reworked(clickhouse_settings, BUILT_IN_REWORK)) == [5, 7]


def test_custom_paths_follow_the_latest_migrate(
    clickhouse_settings: ClickHouseSettings, tmp_path: Path
) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: ['gen/**']", encoding="utf-8")
    with_custom = ReworkSettings(custom_ignored_paths=custom)

    assert asyncio.run(reworked(clickhouse_settings, with_custom)) == [5]
    assert asyncio.run(reworked(clickhouse_settings, BUILT_IN_REWORK)) == [5, 7]


def test_custom_paths_may_replace_the_built_in_list(
    clickhouse_settings: ClickHouseSettings, tmp_path: Path
) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: ['gen/**']", encoding="utf-8")
    replacing = ReworkSettings(custom_ignored_paths=custom, replace_built_in_ignores=True)

    assert asyncio.run(reworked(clickhouse_settings, replacing)) == [1, 3, 5]


async def reworked_before_any_sync(settings: ClickHouseSettings) -> list[int]:
    async with clickhouse_client(settings) as client:
        await ClickHouseMigrator(client).apply()
        await ClickHouseEventStore(client).write(EVENTS)
        await ClickHouseAttributionStore(client).write(ATTRIBUTIONS[0])
        result = await client.query(
            "SELECT pull_request FROM pull_request_outcomes "
            "WHERE reworked_at IS NOT NULL ORDER BY pull_request"
        )
        return [row[0] for row in result.result_rows]


def test_an_empty_ignore_table_ignores_nothing(clickhouse_settings: ClickHouseSettings) -> None:
    assert asyncio.run(reworked_before_any_sync(clickhouse_settings)) == [1, 3, 5, 7]


RE2_CASES = [
    ("uv.lock", "web/uv.lock"),
    ("uv.lock", "uv.locks"),
    ("a+b(c)$.txt", "a+b(c)$.txt"),
    ("**/x/*.json", "a/x/b.json"),
    ("**/x/*.json", "x/b/c.json"),
    ("vendor/", "x/vendor/a.go"),
    ("a**b.txt", "ax/yb.txt"),
    ("file?.txt", "file1.txt"),
]


async def re2_matches(settings: ClickHouseSettings) -> list[bool]:
    async with clickhouse_client(settings) as client:
        matches = []
        for pattern, path in RE2_CASES:
            result = await client.query(
                "SELECT match({path:String}, {regex:String})",
                parameters={"path": path, "regex": ReworkIgnoreList(paths=(pattern,)).regex},
            )
            matches.append(bool(result.result_rows[0][0]))
        return matches


def test_clickhouse_matches_like_python(clickhouse_settings: ClickHouseSettings) -> None:
    expected = [
        re.fullmatch(ReworkIgnoreList(paths=(pattern,)).regex, path) is not None
        for pattern, path in RE2_CASES
    ]
    assert asyncio.run(re2_matches(clickhouse_settings)) == expected
    assert any(expected)
    assert not all(expected)
