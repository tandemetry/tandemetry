import asyncio
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.engine import Attribution, AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import PullRequestAction
from tandemetry.settings import ClickHouseSettings
from tests.storage.metrics_events import (
    HUMAN,
    OTHER_REPO,
    OTHER_REPO_ID,
    REPO,
    REPO_ID,
    agent,
    commit,
    in_other_repo,
    merged,
    pull_request,
    query_view,
    select,
    sha,
    weeks_of,
)

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
WEEK = date(2026, 6, 1)
RECENT = datetime.now(UTC).replace(microsecond=0) - timedelta(days=2)
RECENT_WEEK = (RECENT - timedelta(days=RECENT.weekday())).date()
CLAUDE = agent("Claude Code")
COPILOT = agent("Copilot")


def day(days: float) -> datetime:
    return OPENED_AT + timedelta(days=days)


def stored(days: float) -> datetime:
    return day(days).replace(tzinfo=None)


def opened(number: int, at: datetime = OPENED_AT, body: str = "", branch: str = "fix") -> Event:
    return pull_request(number, PullRequestAction.OPENED, at, body=body, head_branch=branch)


def change(number: int, days: float, *paths: str) -> list[Event]:
    return [opened(number), *merged(number, day(days), paths)]


def revert_commit(number: int, days: float, reverted_sha: str, *paths: str) -> list[Event]:
    message = f"Revert\n\nThis reverts commit {reverted_sha}, reversing changes made to {sha(999)}."
    revert = commit(number, sha(number + 5000), day(days), message)
    return [revert, *merged(number, day(days), paths)]


EVENTS = [
    *change(1, 1, "a.py"),
    *revert_commit(101, 3, sha(1), "a.py"),
    *change(2, 1, "b.py"),
    opened(102, day(13), branch="revert-2-fix"),
    *merged(102, day(14)),
    *change(3, 1, "c.py"),
    opened(103, day(15), branch="revert-3-fix"),
    *merged(103, day(16)),
    *change(4, 1, "d.py"),
    opened(104, day(2), body="Undo.\nReverts ACME/Widgets#4"),
    *merged(104, day(2)),
    *change(5, 1, "e.py"),
    opened(105, day(2), body="Reverts other/repo#5"),
    *merged(105, day(2)),
    *change(6, 1, "f.py"),
    opened(106, day(2), branch="revert-6-fix"),
    *change(7, 1, "g.py"),
    commit(7, sha(7007), day(0.5)),
    *revert_commit(107, 2, sha(7007)),
    opened(8, body="Reverts acme/widgets#8"),
    *merged(8, day(1)),
    *change(9, 1, "src/x.py"),
    *change(10, 4, "src/x.py", "docs.md"),
    *change(11, 30, "src/x.py"),
    *change(12, 2, "other.py"),
    opened(13, RECENT),
    *merged(13, RECENT + timedelta(days=1)),
    *change(20, 1, "tie.py"),
    *change(21, 1, "tie.py"),
    *change(22, 1, "edge.py"),
    *change(23, 15, "edge.py"),
    *change(24, 1, "late.py"),
    opened(25),
    *merged(25, day(15) + timedelta(seconds=1), ["late.py"]),
    *change(26, 1, "orphan.py"),
    *merged(126, day(2), ["orphan.py"]),
    *change(27, 1, "same.py"),
    opened(127, day(1), branch="revert-27-fix"),
    *merged(127, day(1)),
]

ATTRIBUTIONS: list[tuple[int, Attribution]] = [
    (1, CLAUDE),
    (2, HUMAN),
    (3, HUMAN),
    (4, agent("Claude Code", AttributionLabel.MIXED)),
    (5, HUMAN),
    (6, HUMAN),
    (7, COPILOT),
    (8, HUMAN),
    (9, HUMAN),
    (10, CLAUDE),
    (11, HUMAN),
    (12, HUMAN),
    (13, HUMAN),
    *((number, HUMAN) for number in range(20, 28)),
]


async def outcomes(settings: ClickHouseSettings, view: str) -> list[dict[str, Any]]:
    first = [AttributedPullRequest(REPO_ID, REPO, n, a, OPENED_AT) for n, a in ATTRIBUTIONS]
    later = [AttributedPullRequest(REPO_ID, REPO, 2, COPILOT, day(1))]
    return await query_view(settings, view, EVENTS, [first, later])


def test_reverts_and_reworks_per_pull_request(clickhouse_settings: ClickHouseSettings) -> None:
    rows = asyncio.run(outcomes(clickhouse_settings, "pull_request_outcomes"))
    columns = ["pull_request", "cohort", "reverted_at", "reworked_at", "outcome_ready"]
    assert select(rows, columns) == [
        (1, "agent", stored(3), None, True),
        (2, "agent", stored(14), None, True),
        (3, "human", None, None, True),
        (4, "mixed", stored(2), None, True),
        (5, "human", None, None, True),
        (6, "human", None, None, True),
        (7, "agent", stored(2), None, True),
        (8, "human", None, None, True),
        (9, "human", None, stored(4), True),
        (10, "agent", None, None, True),
        (11, "human", None, None, True),
        (12, "human", None, None, True),
        (13, "human", None, None, False),
        (20, "human", None, None, True),
        (21, "human", None, None, True),
        (22, "human", None, stored(15), True),
        (23, "human", None, None, True),
        (24, "human", None, None, True),
        (25, "human", None, None, True),
        (26, "human", None, stored(2), True),
        (27, "human", None, None, True),
    ]
    assert not {"author", "reviewer"} & rows[0].keys()


def test_weekly_outcomes_per_cohort(clickhouse_settings: ClickHouseSettings) -> None:
    rows = weeks_of(asyncio.run(outcomes(clickhouse_settings, "weekly_outcomes")), "all", "cohort")
    columns = ["week", "cohort", "merged", "settled", "reverted", "revert_rate"]
    assert select(rows, columns) == [
        (WEEK, "agent", 4, 4, 3, 0.75),
        (WEEK, "human", 15, 15, 0, 0.0),
        (WEEK, "mixed", 1, 1, 1, 1.0),
        (RECENT_WEEK, "human", 1, 0, 0, None),
    ]
    assert select(rows, ["reworked", "rework_rate"]) == [
        (0, 0.0),
        (3, pytest.approx(3 / 15)),
        (0, 0.0),
        (0, None),
    ]


def test_weekly_outcomes_per_agent(clickhouse_settings: ClickHouseSettings) -> None:
    rows = weeks_of(asyncio.run(outcomes(clickhouse_settings, "weekly_outcomes")), "all", "agent")
    columns = ["week", "agent", "merged", "settled", "reverted", "reworked"]
    assert select(rows, columns) == [
        (WEEK, "Claude Code", 3, 3, 2, 0),
        (WEEK, "Copilot", 2, 2, 2, 0),
    ]


def test_outcomes_stay_in_their_repository(clickhouse_settings: ClickHouseSettings) -> None:
    events = [
        *change(1, 1, "a.py"),
        *revert_commit(101, 3, sha(1), "a.py"),
        *in_other_repo([*change(1, 1, "a.py"), *change(2, 2, "a.py")]),
    ]
    attributions = [
        AttributedPullRequest(REPO_ID, REPO, 1, CLAUDE, OPENED_AT),
        AttributedPullRequest(OTHER_REPO_ID, OTHER_REPO, 1, CLAUDE, OPENED_AT),
        AttributedPullRequest(OTHER_REPO_ID, OTHER_REPO, 2, CLAUDE, OPENED_AT),
    ]
    rows = asyncio.run(query_view(clickhouse_settings, "weekly_outcomes", events, [attributions]))
    columns = ["scope", "repo", "cohort", "agent", "merged", "reverted", "reworked"]
    assert select(rows, columns) == [
        ("all", "", "", "Claude Code", 3, 1, 1),
        ("all", "", "agent", None, 3, 1, 1),
        ("repository", REPO, "", "Claude Code", 1, 1, 0),
        ("repository", OTHER_REPO, "", "Claude Code", 2, 0, 1),
        ("repository", REPO, "agent", None, 1, 1, 0),
        ("repository", OTHER_REPO, "agent", None, 2, 0, 1),
    ]
