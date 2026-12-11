import argparse
import asyncio
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.catalog import Confidence, Signal, SignalKind
from tandemetry.attribution.engine import Attribution, AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.cli import MigrateCommand
from tandemetry.events.envelope import Event, EventPayload, Source
from tandemetry.events.payloads import (
    CheckConclusion,
    CheckRun,
    Commit,
    Merge,
    PullRequest,
    PullRequestAction,
    Review,
)
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tandemetry.storage.clickhouse_attribution import ClickHouseAttributionStore

pytestmark = pytest.mark.integration

REPO_ID = 1296269
REPO = "acme/widgets"
OPENED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
WEEK = date(2026, 11, 30)
NEXT_WEEK = date(2026, 12, 7)
AUTHOR = "octocat"
RULE = Signal(kind=SignalKind.LABEL, value="ai-generated", confidence=Confidence.MEDIUM)
HUMAN = Attribution(label=AttributionLabel.HUMAN)


def at(hours: float) -> datetime:
    return OPENED_AT + timedelta(hours=hours)


def event(occurred_at: datetime, payload: EventPayload) -> Event:
    return Event.create(Source.GITHUB, REPO_ID, REPO, occurred_at, payload)


def pull_request(number: int, action: PullRequestAction, hours: float = 0) -> Event:
    payload = PullRequest(
        number=number, action=action, author=AUTHOR, body="", head_branch="fix", labels=()
    )
    return event(at(hours), payload)


def opened(number: int, hours: float = 0) -> Event:
    return pull_request(number, PullRequestAction.OPENED, hours)


def closed(number: int, hours: float) -> Event:
    return pull_request(number, PullRequestAction.CLOSED, hours)


def merged(number: int, hours: float) -> list[Event]:
    merge = Merge(pull_request=number, merge_commit_sha=f"{number:040x}", files=())
    return [closed(number, hours), event(at(hours), merge)]


def checked(number: int, conclusion: CheckConclusion) -> list[Event]:
    sha = f"{number + 1000:040x}"
    commit = Commit(
        sha=sha,
        pull_request=number,
        author_login=AUTHOR,
        author_email="dev@example.com",
        message="Fix",
    )
    check = CheckRun(check_run_id=number, name="ci", head_sha=sha, conclusion=conclusion)
    return [event(at(0.5), commit), event(at(0.75), check)]


def reviewed(number: int, review_id: int, reviewer: str, hours: float) -> Event:
    return event(at(hours), Review(review_id=review_id, pull_request=number, reviewer=reviewer))


def agent(name: str, label: AttributionLabel = AttributionLabel.AGENT) -> Attribution:
    return Attribution(label=label, agent=name, rule=RULE)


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
    pull_request(4, PullRequestAction.REOPENED, 2),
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


async def metrics(settings: ClickHouseSettings, view: str) -> list[dict[str, Any]]:
    migrate = MigrateCommand(settings)
    await migrate.run(argparse.Namespace())
    await migrate.run(argparse.Namespace())
    async with clickhouse_client(settings) as client:
        events = ClickHouseEventStore(client)
        await events.write([*EVENTS, *EVENTS[:3]])
        await events.write(EVENTS)
        attributions = ClickHouseAttributionStore(client)
        await attributions.write(
            [AttributedPullRequest(REPO_ID, REPO, n, a, OPENED_AT) for n, a in ATTRIBUTIONS]
        )
        await attributions.write([AttributedPullRequest(REPO_ID, REPO, 6, agent("Copilot"), at(1))])
        result = await client.query(
            "SELECT * FROM {view:Identifier} ORDER BY ALL", parameters={"view": view}
        )
        return list(result.named_results())


def select(rows: Sequence[dict[str, Any]], columns: Sequence[str]) -> list[tuple[Any, ...]]:
    return [tuple(row[column] for column in columns) for row in rows]


def test_cohort_metrics_per_week(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(metrics(clickhouse_settings, "weekly_cohort_metrics"))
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
    rows = asyncio.run(metrics(clickhouse_settings, "weekly_cohort_metrics"))
    columns = ["cohort", "median_hours_to_first_review", "median_hours_to_merge"]
    assert select(rows, columns) == [
        ("agent", 2.0, 3.0),
        ("human", None, None),
        ("mixed", None, 10.0),
        ("human", None, None),
    ]


def test_agent_metrics_with_autonomy(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(metrics(clickhouse_settings, "weekly_agent_metrics"))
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
