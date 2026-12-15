import asyncio
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import CheckConclusion, CheckRun, PullRequestAction, Review
from tandemetry.settings import ClickHouseSettings
from tests.storage.metrics_events import (
    AUTHOR,
    HUMAN,
    OTHER_REPO,
    OTHER_REPO_ID,
    REPO,
    REPO_ID,
    agent,
    commit,
    event,
    in_other_repo,
    pull_request,
    query_view,
    select,
    sha,
    weeks_of,
)
from tests.storage.metrics_events import merged as merged_at

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
WEEK = date(2026, 11, 30)
NEXT_WEEK = date(2026, 12, 7)


def at(hours: float) -> datetime:
    return OPENED_AT + timedelta(hours=hours)


def opened(number: int, hours: float = 0) -> Event:
    return pull_request(number, PullRequestAction.OPENED, at(hours))


def closed(number: int, hours: float) -> Event:
    return pull_request(number, PullRequestAction.CLOSED, at(hours))


def merged(number: int, hours: float) -> list[Event]:
    return merged_at(number, at(hours))


def checked(number: int, conclusion: CheckConclusion) -> list[Event]:
    head = sha(number + 1000)
    check = CheckRun(check_run_id=number, name="ci", head_sha=head, conclusion=conclusion)
    return [commit(number, head, at(0.5)), event(at(0.75), check)]


def reviewed(number: int, review_id: int, reviewer: str, hours: float) -> Event:
    return event(at(hours), Review(review_id=review_id, pull_request=number, reviewer=reviewer))


EVENTS = [
    opened(1),
    reviewed(1, 11, AUTHOR, 1),
    reviewed(1, 12, "reviewer", 2),
    reviewed(1, 13, "lead", 3),
    *merged(1, 5),
    *checked(1, CheckConclusion.SUCCESS),
    opened(2),
    *checked(2, CheckConclusion.FAILURE),
    opened(3),
    *merged(3, 10),
    *checked(3, CheckConclusion.TIMED_OUT),
    opened(4),
    closed(4, 1),
    pull_request(4, PullRequestAction.REOPENED, at(2)),
    *checked(4, CheckConclusion.CANCELLED),
    opened(5, 7 * 24),
    closed(5, 7 * 24 + 1),
    opened(6),
    *merged(6, 1),
    *merged(8, 1),
    opened(9),
]

ATTRIBUTIONS = [
    (1, agent("Claude Code")),
    (2, agent("Claude Code")),
    (3, agent("Claude Code", AttributionLabel.MIXED)),
    (4, HUMAN),
    (5, HUMAN),
    (6, HUMAN),
    (8, HUMAN),
]


OTHER_EVENTS = in_other_repo([opened(30), *merged(30, 2), opened(31)])
OTHER_ATTRIBUTIONS = [
    AttributedPullRequest(OTHER_REPO_ID, OTHER_REPO, 30, agent("Claude Code"), OPENED_AT),
    AttributedPullRequest(OTHER_REPO_ID, OTHER_REPO, 31, HUMAN, OPENED_AT),
]


async def metrics(
    settings: ClickHouseSettings, view: str, other_repo: bool = False
) -> list[dict[str, Any]]:
    first = [AttributedPullRequest(REPO_ID, REPO, n, a, OPENED_AT) for n, a in ATTRIBUTIONS]
    later = [AttributedPullRequest(REPO_ID, REPO, 6, agent("Copilot"), at(1))]
    if not other_repo:
        return await query_view(settings, view, EVENTS, [first, later])
    return await query_view(
        settings, view, [*EVENTS, *OTHER_EVENTS], [first, later, OTHER_ATTRIBUTIONS]
    )


async def all_repositories(settings: ClickHouseSettings, breakdown: str) -> list[dict[str, Any]]:
    return weeks_of(await metrics(settings, "weekly_metrics"), "all", breakdown)


def test_cohort_metrics_per_week(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(all_repositories(clickhouse_settings, "cohort"))
    columns = ["week", "cohort", "pull_requests", "closed", "merged", "ci_failed"]
    assert select(rows, columns) == [
        (WEEK, "agent", 3, 2, 2, 1),
        (WEEK, "human", 1, 0, 0, 0),
        (WEEK, "mixed", 1, 1, 1, 1),
        (NEXT_WEEK, "human", 1, 1, 0, 0),
    ]
    rates = ["pr_share", "merge_rate", "ci_failure_rate"]
    assert select(rows, rates) == [
        pytest.approx((0.6, 1.0, 1 / 3)),
        (pytest.approx(0.2), None, 0.0),
        pytest.approx((0.2, 1.0, 1.0)),
        (1.0, 0.0, 0.0),
    ]


def test_review_time_skips_self_reviews(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(all_repositories(clickhouse_settings, "cohort"))
    columns = ["cohort", "median_hours_to_first_review", "median_hours_to_merge"]
    assert select(rows, columns) == [
        ("agent", 2.0, 3.0),
        ("human", None, None),
        ("mixed", None, 10.0),
        ("human", None, None),
    ]


def test_agent_metrics_with_autonomy(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(all_repositories(clickhouse_settings, "agent"))
    columns = ["week", "agent", "pull_requests", "mixed", "merged", "autonomy", "ci_failed"]
    assert select(rows, columns) == [
        (WEEK, "Claude Code", 3, 1, 2, 0.5, 2),
        (WEEK, "Copilot", 1, 0, 1, 1.0, 0),
    ]
    rates = ["pr_share", "ci_failure_rate", "median_hours_to_merge"]
    assert select(rows, rates) == [
        pytest.approx((0.6, 2 / 3, 7.5)),
        pytest.approx((0.2, 0.0, 1.0)),
    ]


def test_facts_expose_no_individual(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(metrics(clickhouse_settings, "pull_request_facts"))
    assert [(row["pull_request"], row["cohort"]) for row in rows] == [
        (1, "agent"),
        (2, "agent"),
        (3, "mixed"),
        (4, "human"),
        (5, "human"),
        (6, "agent"),
    ]
    assert not {"author", "reviewer"} & rows[0].keys()


def test_metrics_per_repository_add_up_to_all(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(metrics(clickhouse_settings, "weekly_metrics", other_repo=True))
    week = [row for row in rows if row["week"] == WEEK]
    columns = ["scope", "repo_id", "repo", "cohort", "agent", "pull_requests", "merged"]
    assert select(weeks_of(week, "all", "cohort"), columns) == [
        ("all", 0, "", "agent", None, 4, 3),
        ("all", 0, "", "human", None, 2, 0),
        ("all", 0, "", "mixed", None, 1, 1),
    ]
    assert select(weeks_of(week, "repository", "cohort"), columns) == [
        ("repository", REPO_ID, REPO, "agent", None, 3, 2),
        ("repository", REPO_ID, REPO, "human", None, 1, 0),
        ("repository", REPO_ID, REPO, "mixed", None, 1, 1),
        ("repository", OTHER_REPO_ID, OTHER_REPO, "agent", None, 1, 1),
        ("repository", OTHER_REPO_ID, OTHER_REPO, "human", None, 1, 0),
    ]
    assert select(weeks_of(week, "repository", "agent"), ["repo", "cohort", "agent"]) == [
        (REPO, "", "Claude Code"),
        (REPO, "", "Copilot"),
        (OTHER_REPO, "", "Claude Code"),
    ]


def test_shares_divide_by_the_pull_requests_of_their_scope(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    rows = asyncio.run(metrics(clickhouse_settings, "weekly_metrics", other_repo=True))
    week = [row for row in rows if row["week"] == WEEK]
    shares = ["repo", "cohort", "agent", "pr_share"]
    assert select(weeks_of(week, "all", "agent"), shares) == [
        ("", "", "Claude Code", pytest.approx(4 / 7)),
        ("", "", "Copilot", pytest.approx(1 / 7)),
    ]
    assert select(weeks_of(week, "repository", "cohort"), shares) == [
        (REPO, "agent", None, pytest.approx(3 / 5)),
        (REPO, "human", None, pytest.approx(1 / 5)),
        (REPO, "mixed", None, pytest.approx(1 / 5)),
        (OTHER_REPO, "agent", None, 0.5),
        (OTHER_REPO, "human", None, 0.5),
    ]
    assert select(weeks_of(week, "repository", "agent"), shares)[-1] == (
        OTHER_REPO,
        "",
        "Claude Code",
        0.5,
    )
    assert not {"author", "reviewer"} & rows[0].keys()
