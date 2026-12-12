import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import (
    FileChange,
    LineRange,
    PullRequest,
    PullRequestAction,
    PushedCommit,
)
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import (
    EVENT_COLUMNS,
    EVENTS_TABLE,
    ClickHouseEventStore,
    EventRow,
    clickhouse_client,
    event_row,
)
from tests.storage.metrics_events import (
    HUMAN,
    REPO,
    REPO_ID,
    merged_files,
    pull_request,
    pushed,
    query_view,
    sha,
)

pytestmark = pytest.mark.integration

OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
WRITTEN = (10, 12)


def day(days: float) -> datetime:
    return OPENED_AT + timedelta(days=days)


def lines(path: str, old: tuple[int, int], new: tuple[int, int] = WRITTEN) -> FileChange:
    return FileChange(
        path=path,
        additions=1,
        deletions=1,
        old_ranges=(LineRange(start=old[0], end=old[1]),),
        new_ranges=(LineRange(start=new[0], end=new[1]),),
    )


def unknown(path: str) -> FileChange:
    return FileChange(path=path, additions=1, deletions=1)


def change(number: int, days: float, *files: FileChange, branch: str = "fix") -> list[Event]:
    opened = pull_request(number, PullRequestAction.OPENED, OPENED_AT, head_branch=branch)
    return [opened, *merged_files(number, day(days), files)]


def edited(earlier: int, path: str, later_lines: tuple[int, int], days: float = 3) -> list[Event]:
    return [
        *change(earlier, 1, lines(path, WRITTEN)),
        *change(earlier + 1, days, lines(path, later_lines)),
    ]


EVENTS = [
    *edited(10, "overlap.py", (11, 11)),
    *edited(20, "adjacent.py", (13, 13)),
    *edited(30, "disjoint.py", (40, 41)),
    *edited(40, "inserted_inside.py", (11, 10)),
    *edited(50, "inserted_after.py", (13, 12)),
    *edited(60, "late.py", (11, 11), days=16),
    *change(70, 1, lines("reverted.py", WRITTEN)),
    *change(71, 3, lines("reverted.py", (11, 11)), branch="revert-70-fix"),
    *change(80, 1, unknown("stored_before.py")),
    *change(81, 3, lines("stored_before.py", (40, 41))),
    *change(90, 1, lines("later_unknown.py", WRITTEN)),
    *change(91, 3, unknown("later_unknown.py")),
    *change(100, 1, lines("pushed.py", WRITTEN)),
    pushed(sha(1001), day(3), PushedCommit(sha=sha(1001), message="Tweak", paths=("pushed.py",))),
    *change(110, 1, lines("second.py", WRITTEN)),
    *change(111, 2, lines("second.py", (50, 50), (50, 50))),
    *change(112, 5, lines("second.py", (11, 11))),
    *edited(120, "uv.lock", (11, 11)),
]
NUMBERS = sorted({e.payload.number for e in EVENTS if isinstance(e.payload, PullRequest)})
ATTRIBUTIONS = [[AttributedPullRequest(REPO_ID, REPO, n, HUMAN, OPENED_AT) for n in NUMBERS]]


def reworked(rows: list[dict[str, Any]]) -> dict[int, datetime]:
    return {row["pull_request"]: row["reworked_at"] for row in rows if row["reworked_at"]}


def test_only_a_later_change_to_the_same_lines_within_the_window_is_rework(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    rows = asyncio.run(
        query_view(clickhouse_settings, "pull_request_outcomes", EVENTS, ATTRIBUTIONS)
    )
    assert reworked(rows) == {
        10: day(3).replace(tzinfo=None),
        40: day(3).replace(tzinfo=None),
        80: day(3).replace(tzinfo=None),
        90: day(3).replace(tzinfo=None),
        100: day(3).replace(tzinfo=None),
        110: day(5).replace(tzinfo=None),
    }


def test_the_newest_stored_merge_decides_the_changed_lines(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    before = [*change(1, 1, unknown("a.py")), *change(2, 3, lines("a.py", (40, 41)))]
    attributions = [[AttributedPullRequest(REPO_ID, REPO, n, HUMAN, OPENED_AT) for n in (1, 2)]]

    async def reworked_after_backfill() -> tuple[dict[int, datetime], dict[int, datetime]]:
        rows = await query_view(clickhouse_settings, "pull_request_outcomes", before, attributions)
        async with clickhouse_client(clickhouse_settings) as client:
            await ClickHouseEventStore(client).write(
                merged_files(1, day(1), [lines("a.py", WRITTEN)])
            )
            result = await client.query("SELECT * FROM pull_request_outcomes ORDER BY ALL")
            return reworked(rows), reworked(list(result.named_results()))

    first, rebackfilled = asyncio.run(reworked_after_backfill())
    assert (first, rebackfilled) == ({1: day(3).replace(tzinfo=None)}, {})


def stored_before_ranges(event: Event) -> EventRow:
    event_id, source, repo_id, repo, kind, occurred_at, _ = event_row(event)
    legacy = event.payload.model_dump_json(
        exclude={"files": {"__all__": {"old_ranges", "new_ranges"}}}
    )
    return event_id, source, repo_id, repo, kind, occurred_at, legacy


def test_a_merge_stored_before_line_ranges_is_reworked_file_level(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    *events, legacy_merge = change(1, 1, unknown("legacy.py"))
    later = change(2, 3, lines("legacy.py", (40, 41)))
    attributions = [[AttributedPullRequest(REPO_ID, REPO, n, HUMAN, OPENED_AT) for n in (1, 2)]]

    async def outcomes() -> dict[int, datetime]:
        rows = await query_view(
            clickhouse_settings, "pull_request_outcomes", [*events, *later], attributions
        )
        assert reworked(rows) == {}
        async with clickhouse_client(clickhouse_settings) as client:
            await client.insert(
                EVENTS_TABLE, [stored_before_ranges(legacy_merge)], column_names=EVENT_COLUMNS
            )
            result = await client.query("SELECT * FROM pull_request_outcomes ORDER BY ALL")
            return reworked(list(result.named_results()))

    assert "old_ranges" not in stored_before_ranges(legacy_merge)[-1]
    assert asyncio.run(outcomes()) == {1: day(3).replace(tzinfo=None)}
