import argparse
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from tandemetry.attribution.catalog import Confidence, Signal, SignalKind
from tandemetry.attribution.engine import Attribution, AttributionLabel
from tandemetry.attribution.pipeline import AttributedPullRequest
from tandemetry.events.envelope import Event, EventPayload, Source
from tandemetry.events.payloads import (
    Commit,
    FileChange,
    Merge,
    PullRequest,
    PullRequestAction,
    Push,
    PushedCommit,
)
from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tandemetry.storage.clickhouse_attribution import ClickHouseAttributionStore
from tests.cli.support import clickhouse_migration

REPO_ID = 1296269
REPO = "acme/widgets"
OTHER_REPO_ID = 7770001
OTHER_REPO = "acme/gadgets"
AUTHOR = "octocat"
RULE = Signal(kind=SignalKind.LABEL, value="ai-generated", confidence=Confidence.MEDIUM)
HUMAN = Attribution(label=AttributionLabel.HUMAN)
BUILT_IN_REWORK = ReworkSettings()


def agent(name: str, label: AttributionLabel = AttributionLabel.AGENT) -> Attribution:
    return Attribution(label=label, agent=name, rule=RULE)


def sha(number: int) -> str:
    return f"{number:040x}"


def event(occurred_at: datetime, payload: EventPayload) -> Event:
    return Event.create(Source.GITHUB, REPO_ID, REPO, occurred_at, payload)


def in_other_repo(events: Sequence[Event]) -> list[Event]:
    """The same events, newly identified, in `OTHER_REPO`."""
    return [
        Event.create(Source.GITHUB, OTHER_REPO_ID, OTHER_REPO, each.occurred_at, each.payload)
        for each in events
    ]


def pull_request(
    number: int,
    action: PullRequestAction,
    occurred_at: datetime,
    body: str = "",
    head_branch: str = "fix",
) -> Event:
    payload = PullRequest(
        number=number,
        action=action,
        author=AUTHOR,
        body=body,
        head_branch=head_branch,
        labels=(),
    )
    return event(occurred_at, payload)


def merged(number: int, occurred_at: datetime, paths: Sequence[str] = ()) -> list[Event]:
    files = [FileChange(path=path, additions=1, deletions=0) for path in paths]
    return merged_files(number, occurred_at, files)


def merged_files(number: int, occurred_at: datetime, files: Sequence[FileChange]) -> list[Event]:
    merge = Merge(pull_request=number, merge_commit_sha=sha(number), files=tuple(files))
    return [
        pull_request(number, PullRequestAction.CLOSED, occurred_at),
        event(occurred_at, merge),
    ]


def commit(number: int, commit_sha: str, occurred_at: datetime, message: str = "Fix") -> Event:
    payload = Commit(
        sha=commit_sha,
        pull_request=number,
        author_login=AUTHOR,
        author_email="dev@example.com",
        message=message,
    )
    return event(occurred_at, payload)


def pushed(head_sha: str, occurred_at: datetime, *commits: PushedCommit) -> Event:
    return event(occurred_at, Push(head_sha=head_sha, commits=commits))


async def store(
    settings: ClickHouseSettings,
    events: Sequence[Event],
    attribution_batches: Sequence[Sequence[AttributedPullRequest]],
    rework: ReworkSettings = BUILT_IN_REWORK,
) -> None:
    """Migrate twice, then store every event at least twice and the attributions."""
    migrate = clickhouse_migration(settings, rework)
    await migrate.run(argparse.Namespace())
    await migrate.run(argparse.Namespace())
    async with clickhouse_client(settings) as client:
        events_store = ClickHouseEventStore(client)
        await events_store.write([*events, *events[:3]])
        await events_store.write(events)
        attributions = ClickHouseAttributionStore(client)
        for batch in attribution_batches:
            await attributions.write(batch)


async def query_view(
    settings: ClickHouseSettings,
    view: str,
    events: Sequence[Event],
    attribution_batches: Sequence[Sequence[AttributedPullRequest]],
    rework: ReworkSettings = BUILT_IN_REWORK,
) -> list[dict[str, Any]]:
    """Rows of a view over the stored events and attributions."""
    await store(settings, events, attribution_batches, rework)
    async with clickhouse_client(settings) as client:
        result = await client.query(
            "SELECT * FROM {view:Identifier} ORDER BY ALL", parameters={"view": view}
        )
        return list(result.named_results())


def weeks_of(rows: Sequence[dict[str, Any]], scope: str, breakdown: str) -> list[dict[str, Any]]:
    """The rows of a weekly view in one scope (`all`, `repository`) and breakdown."""
    return [row for row in rows if row["scope"] == scope and row["breakdown"] == breakdown]


def select(rows: Sequence[dict[str, Any]], columns: Sequence[str]) -> list[tuple[Any, ...]]:
    return [tuple(row[column] for column in columns) for row in rows]
