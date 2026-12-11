import asyncio
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta

import pytest

from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.payloads import PullRequestAction, PushedCommit
from tandemetry.metrics.report import CohortWeek, MetricsUnavailableError, WeekRange
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tandemetry.storage.clickhouse_metrics import ClickHouseMetricsReader
from tests.storage.metrics_events import (
    HUMAN,
    REPO,
    REPO_ID,
    agent,
    merged,
    pull_request,
    pushed,
    sha,
    store,
)

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
WEEK = date(2026, 6, 1)
NEXT_WEEK = date(2026, 6, 8)
CLAUDE = agent("Claude Code")
REVERT = f"This reverts commit {sha(1)}."


def day(days: int) -> datetime:
    return OPENED_AT + timedelta(days=days)


EVENTS = [
    pull_request(1, PullRequestAction.OPENED, OPENED_AT),
    *merged(1, day(1), ["a.py"]),
    pushed(sha(9001), day(3), PushedCommit(sha=sha(9001), message=REVERT, paths=["a.py"])),
    pull_request(2, PullRequestAction.OPENED, OPENED_AT),
    pull_request(3, PullRequestAction.OPENED, day(7)),
    *merged(3, day(8), ["b.py"]),
    pull_request(4, PullRequestAction.OPENED, day(21)),
]
ATTRIBUTIONS = [
    [
        AttributedPullRequest(REPO_ID, REPO, 1, CLAUDE, OPENED_AT),
        AttributedPullRequest(REPO_ID, REPO, 2, HUMAN, OPENED_AT),
        AttributedPullRequest(REPO_ID, REPO, 3, CLAUDE, OPENED_AT),
        AttributedPullRequest(REPO_ID, REPO, 4, HUMAN, OPENED_AT),
    ]
]


async def cohort_weeks(settings: ClickHouseSettings, weeks: WeekRange) -> Sequence[CohortWeek]:
    async with clickhouse_client(settings) as client:
        return await ClickHouseMetricsReader(client).cohort_weeks(weeks)


def test_cohort_weeks_join_metrics_and_outcomes(clickhouse_settings: ClickHouseSettings) -> None:
    asyncio.run(store(clickhouse_settings, EVENTS, ATTRIBUTIONS))
    rows = asyncio.run(cohort_weeks(clickhouse_settings, WeekRange(start=WEEK, end=NEXT_WEEK)))
    assert [
        (row.week, row.cohort, row.pull_requests, row.merged, row.settled, row.reverted)
        for row in rows
    ] == [
        (WEEK, "agent", 1, 1, 1, 1),
        (WEEK, "human", 1, 0, 0, 0),
        (NEXT_WEEK, "agent", 1, 1, 1, 0),
    ]
    assert [(row.revert_rate, row.rework_rate) for row in rows] == [
        (1.0, 0.0),
        (None, None),
        (0.0, 0.0),
    ]
    assert rows[1].merge_rate is None
    assert rows[1].median_hours_to_merge is None
    assert rows[0].median_hours_to_merge == 24.0


def test_a_store_without_views_is_unavailable(clickhouse_settings: ClickHouseSettings) -> None:
    with pytest.raises(MetricsUnavailableError):
        asyncio.run(cohort_weeks(clickhouse_settings, WeekRange(start=WEEK, end=WEEK)))
