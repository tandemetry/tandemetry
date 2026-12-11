import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import PullRequestAction, PushedCommit
from tandemetry.settings import ClickHouseSettings
from tests.storage.metrics_events import (
    HUMAN,
    REPO,
    REPO_ID,
    commit,
    merged,
    pull_request,
    pushed,
    query_view,
    select,
    sha,
)

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)


def day(days: float) -> datetime:
    return OPENED_AT + timedelta(days=days)


def stored(days: float) -> datetime:
    return day(days).replace(tzinfo=None)


def change(number: int, *paths: str) -> list[Event]:
    opened = pull_request(number, PullRequestAction.OPENED, OPENED_AT)
    return [opened, *merged(number, day(1), paths)]


def direct(commit_sha: str, *paths: str, message: str = "Fix") -> PushedCommit:
    return PushedCommit(sha=commit_sha, message=message, paths=paths)


def reverting(reverted_sha: str, commit_sha: str) -> PushedCommit:
    return direct(commit_sha, message=f'Revert "x"\n\nThis reverts commit {reverted_sha}.')


EVENTS = [
    *change(1, "a.py"),
    pushed(sha(9001), day(3), direct(sha(9001), "a.py", message=f"This reverts commit {sha(1)}.")),
    *change(2, "b.py"),
    pushed(sha(9002), day(16), reverting(sha(2), sha(9002))),
    *change(3, "c.py"),
    commit(3, sha(3003), day(0.5)),
    pushed(sha(9003), day(2), reverting(sha(3003), sha(9003))),
    *change(4, "d.py"),
    pushed(sha(9004), day(5), direct(sha(9004), "d.py")),
    *change(5, "e.py"),
    pull_request(6, PullRequestAction.OPENED, OPENED_AT),
    *merged(6, day(3), ["x.py"]),
    pushed(sha(6), day(3), direct(sha(9061), "e.py"), direct(sha(6), "x.py")),
    *change(7, "f.py"),
    commit(7, sha(7007), day(0.5)),
    pushed(sha(7), day(1), direct(sha(7007), "f.py"), direct(sha(7), "f.py")),
    *change(9, "g.py"),
    commit(9, sha(9009), day(0.5)),
    *change(10, "h.py"),
    pushed(sha(9100), day(2), direct(sha(9009), "g.py"), direct(sha(9100), "h.py")),
    *change(11, "i.py"),
    pushed(sha(9111), day(4), direct(sha(9111), "i.py")),
    pushed(sha(9112), day(3), direct(sha(9111), "i.py"), direct(sha(9112))),
    *change(12, "uv.lock", "j.py"),
    pushed(sha(9012), day(2), direct(sha(9012), "uv.lock")),
]
NUMBERS = (1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12)
ATTRIBUTIONS = [[AttributedPullRequest(REPO_ID, REPO, n, HUMAN, OPENED_AT) for n in NUMBERS]]


def test_direct_pushes_revert_and_rework_merged_pull_requests(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    rows = asyncio.run(
        query_view(clickhouse_settings, "pull_request_outcomes", EVENTS, ATTRIBUTIONS)
    )
    assert select(rows, ["pull_request", "reverted_at", "reworked_at"]) == [
        (1, stored(3), None),
        (2, None, None),
        (3, stored(2), None),
        (4, None, stored(5)),
        (5, None, None),
        (6, None, None),
        (7, None, None),
        (9, None, None),
        (10, None, stored(2)),
        (11, None, stored(3)),
        (12, None, None),
    ]
