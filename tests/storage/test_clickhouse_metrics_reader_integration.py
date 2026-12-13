import asyncio
from collections.abc import Callable, Coroutine, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event, Source
from tandemetry.events.payloads import PullRequestAction, PushedCommit
from tandemetry.metrics.report import AgentWeek, CohortWeek, MetricsUnavailableError, WeekRange
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tandemetry.storage.clickhouse_metrics import ClickHouseMetricsReader
from tests.storage.metrics_events import (
    HUMAN,
    OTHER_REPO,
    OTHER_REPO_ID,
    REPO,
    REPO_ID,
    agent,
    in_other_repo,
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
COPILOT_WITH_HUMAN = agent("Copilot", AttributionLabel.MIXED)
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


AGENT_EVENTS = [
    *EVENTS,
    pull_request(5, PullRequestAction.OPENED, OPENED_AT),
    *merged(5, day(2), ["c.py"]),
]
AGENT_ATTRIBUTIONS = [
    [*ATTRIBUTIONS[0], AttributedPullRequest(REPO_ID, REPO, 5, COPILOT_WITH_HUMAN, OPENED_AT)]
]


OTHER_EVENTS = [
    *EVENTS,
    *in_other_repo(
        [
            pull_request(10, PullRequestAction.OPENED, OPENED_AT),
            pull_request(11, PullRequestAction.OPENED, day(7)),
        ]
    ),
]
OTHER_ATTRIBUTIONS = [
    [
        *ATTRIBUTIONS[0],
        AttributedPullRequest(OTHER_REPO_ID, "acme/old-gadgets", 10, CLAUDE, OPENED_AT),
        AttributedPullRequest(OTHER_REPO_ID, OTHER_REPO, 11, CLAUDE, day(7)),
    ]
]
BOTH_WEEKS = WeekRange(start=WEEK, end=NEXT_WEEK)


async def cohort_weeks(
    settings: ClickHouseSettings, weeks: WeekRange, repo: str | None = None
) -> Sequence[CohortWeek]:
    async with clickhouse_client(settings) as client:
        return await ClickHouseMetricsReader(client).cohort_weeks(weeks, repo)


async def agent_weeks(
    settings: ClickHouseSettings, weeks: WeekRange, repo: str | None = None
) -> Sequence[AgentWeek]:
    async with clickhouse_client(settings) as client:
        return await ClickHouseMetricsReader(client).agent_weeks(weeks, repo)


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


def test_agent_weeks_join_metrics_and_outcomes_per_agent(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    asyncio.run(store(clickhouse_settings, AGENT_EVENTS, AGENT_ATTRIBUTIONS))
    rows = asyncio.run(agent_weeks(clickhouse_settings, WeekRange(start=WEEK, end=NEXT_WEEK)))
    assert [
        (row.week, row.agent, row.pull_requests, row.mixed, row.merged, row.settled, row.reverted)
        for row in rows
    ] == [
        (WEEK, "Claude Code", 1, 0, 1, 1, 1),
        (WEEK, "Copilot", 1, 1, 1, 1, 0),
        (NEXT_WEEK, "Claude Code", 1, 0, 1, 1, 0),
    ]
    assert [(row.pr_share, row.autonomy, row.revert_rate) for row in rows] == [
        (pytest.approx(1 / 3), 1.0, 1.0),
        (pytest.approx(1 / 3), 0.0, 0.0),
        (1.0, 1.0, 0.0),
    ]
    assert rows[1].merged_autonomously == 0


def test_without_a_repository_the_weeks_cover_all(clickhouse_settings: ClickHouseSettings) -> None:
    asyncio.run(store(clickhouse_settings, OTHER_EVENTS, OTHER_ATTRIBUTIONS))
    rows = asyncio.run(cohort_weeks(clickhouse_settings, BOTH_WEEKS))
    assert [(row.week, row.cohort, row.pull_requests, row.settled) for row in rows] == [
        (WEEK, "agent", 2, 1),
        (WEEK, "human", 1, 0),
        (NEXT_WEEK, "agent", 2, 1),
    ]


def test_a_repository_is_read_alone(clickhouse_settings: ClickHouseSettings) -> None:
    asyncio.run(store(clickhouse_settings, OTHER_EVENTS, OTHER_ATTRIBUTIONS))
    rows = asyncio.run(cohort_weeks(clickhouse_settings, BOTH_WEEKS, "ACME/Gadgets"))
    assert [
        (row.week, row.cohort, row.pull_requests, row.pr_share, row.settled, row.revert_rate)
        for row in rows
    ] == [
        (WEEK, "agent", 1, 1.0, 0, None),
        (NEXT_WEEK, "agent", 1, 1.0, 0, None),
    ]
    agents = asyncio.run(agent_weeks(clickhouse_settings, BOTH_WEEKS, REPO))
    assert [(row.week, row.agent, row.settled, row.reverted) for row in agents] == [
        (WEEK, "Claude Code", 1, 1),
        (NEXT_WEEK, "Claude Code", 1, 0),
    ]


@pytest.mark.parametrize(("repo", "weeks"), [("acme/old-gadgets", 2), ("acme/unknown", 0)])
def test_a_repository_is_found_by_any_of_its_names(
    clickhouse_settings: ClickHouseSettings, repo: str, weeks: int
) -> None:
    asyncio.run(store(clickhouse_settings, OTHER_EVENTS, OTHER_ATTRIBUTIONS))
    assert len(asyncio.run(agent_weeks(clickhouse_settings, BOTH_WEEKS, repo))) == weeks


REUSED_NAME_EVENTS = [
    *OTHER_EVENTS,
    Event.create(
        Source.GITHUB,
        8880001,
        "acme/old-gadgets",
        OPENED_AT,
        pull_request(12, PullRequestAction.OPENED, OPENED_AT).payload,
    ),
]
REUSED_NAME_ATTRIBUTIONS = [
    [
        *OTHER_ATTRIBUTIONS[0],
        AttributedPullRequest(8880001, "acme/old-gadgets", 12, CLAUDE, day(14)),
    ]
]


def test_a_reused_name_reads_the_repository_that_carried_it_last(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    asyncio.run(store(clickhouse_settings, REUSED_NAME_EVENTS, REUSED_NAME_ATTRIBUTIONS))
    rows = asyncio.run(agent_weeks(clickhouse_settings, BOTH_WEEKS, "acme/old-gadgets"))
    assert [(row.week, row.pull_requests) for row in rows] == [(WEEK, 1)]


async def repository_names(settings: ClickHouseSettings) -> list[tuple[Any, ...]]:
    async with clickhouse_client(settings) as client:
        result = await client.query(
            "SELECT DISTINCT week, repo FROM weekly_metrics "
            "WHERE scope = 'repository' AND repo_id = {repo_id:UInt64} ORDER BY week",
            parameters={"repo_id": OTHER_REPO_ID},
        )
        return [tuple(row) for row in result.result_rows]


def test_a_renamed_repository_carries_its_newest_name_in_every_week(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    asyncio.run(store(clickhouse_settings, OTHER_EVENTS, OTHER_ATTRIBUTIONS))
    names = asyncio.run(repository_names(clickhouse_settings))
    assert names == [(WEEK, OTHER_REPO), (NEXT_WEEK, OTHER_REPO)]


@pytest.mark.parametrize("read", [cohort_weeks, agent_weeks])
def test_a_store_without_views_is_unavailable(
    clickhouse_settings: ClickHouseSettings,
    read: Callable[[ClickHouseSettings, WeekRange], Coroutine[Any, Any, Sequence[object]]],
) -> None:
    with pytest.raises(MetricsUnavailableError):
        asyncio.run(read(clickhouse_settings, WeekRange(start=WEEK, end=WEEK)))
