import argparse
import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from tandemetry.attribution.catalog import Confidence, Signal, SignalKind
from tandemetry.attribution.engine import Attribution, AttributionLabel
from tandemetry.attribution.pipeline import (
    AttributedPullRequest,
    PullRequestHistory,
    PullRequestKey,
)
from tandemetry.cli.streams import MigrateCommand
from tandemetry.events.envelope import Event, EventPayload, Source
from tandemetry.events.payloads import Commit, PullRequest, PullRequestAction
from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tandemetry.storage.clickhouse_attribution import (
    ClickHouseAttributionStore,
    ClickHousePullRequestHistories,
)

pytestmark = pytest.mark.integration

REPO_ID = 1296269
OPENED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
LABEL_RULE = Signal(kind=SignalKind.LABEL, value="ai-generated", confidence=Confidence.MEDIUM)


def event(occurred_at: datetime, payload: EventPayload, repo: str = "acme/widgets") -> Event:
    return Event.create(Source.GITHUB, REPO_ID, repo, occurred_at, payload)


def pull_request(action: PullRequestAction, body: str, number: int = 7) -> PullRequest:
    return PullRequest(
        number=number, action=action, author="octocat", body=body, head_branch="fix", labels=()
    )


def commit(sha: int, pull_request: int = 7) -> Commit:
    return Commit(
        sha=f"{sha:040x}",
        pull_request=pull_request,
        author_login="octocat",
        author_email="dev@example.com",
        message="Fix the bug",
    )


async def migrated_histories(
    settings: ClickHouseSettings, events: Sequence[Event], keys: Sequence[PullRequestKey]
) -> Sequence[PullRequestHistory]:
    await MigrateCommand(settings, ReworkSettings()).run(argparse.Namespace())
    async with clickhouse_client(settings) as client:
        store = ClickHouseEventStore(client)
        await store.write(events)
        await store.write(events)
        return await ClickHousePullRequestHistories(client).load(keys)


def test_history_is_the_latest_snapshot_with_each_commit_once(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    edited = pull_request(PullRequestAction.EDITED, "Generated with Claude Code")
    events = [
        event(OPENED_AT + timedelta(hours=2), edited, repo="acme/renamed"),
        event(OPENED_AT, pull_request(PullRequestAction.OPENED, "Fixes a bug.")),
        event(OPENED_AT + timedelta(minutes=1), commit(1)),
        event(OPENED_AT + timedelta(minutes=2), commit(2)),
        event(OPENED_AT + timedelta(minutes=3), commit(3, pull_request=8)),
        event(OPENED_AT, pull_request(PullRequestAction.OPENED, "Other.", number=9)),
    ]
    histories = asyncio.run(
        migrated_histories(
            clickhouse_settings, events, [PullRequestKey(REPO_ID, 7), PullRequestKey(REPO_ID, 8)]
        )
    )
    assert histories == [
        PullRequestHistory(REPO_ID, "acme/renamed", edited, (commit(1), commit(2)))
    ]


async def attribute_twice(settings: ClickHouseSettings) -> list[Sequence[object]]:
    await MigrateCommand(settings, ReworkSettings()).run(argparse.Namespace())
    human = Attribution(label=AttributionLabel.HUMAN)
    agent = Attribution(label=AttributionLabel.AGENT, agent="Claude Code", rule=LABEL_RULE)
    async with clickhouse_client(settings) as client:
        store = ClickHouseAttributionStore(client)
        await store.write([AttributedPullRequest(REPO_ID, "acme/widgets", 7, human, OPENED_AT)])
        later = OPENED_AT + timedelta(minutes=5)
        await store.write([AttributedPullRequest(REPO_ID, "acme/widgets", 7, agent, later)])
        result = await client.query(
            "SELECT pull_request, label, agent, rule_kind, confidence "
            "FROM pull_request_attributions FINAL"
        )
        return list(result.result_rows)


def test_latest_attribution_of_a_pull_request_wins(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    rows = asyncio.run(attribute_twice(clickhouse_settings))
    assert rows == [(7, "agent", "Claude Code", "label", "medium")]
