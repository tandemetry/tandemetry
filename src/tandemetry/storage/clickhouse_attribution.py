from collections import defaultdict
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from functools import partial
from typing import Any, Protocol

from tandemetry.attribution.engine import AttributionEngine
from tandemetry.attribution.pipeline import (
    AttributedPullRequest,
    PullRequestAttributor,
    PullRequestHistory,
    PullRequestKey,
)
from tandemetry.events.payloads import Commit, PullRequest
from tandemetry.settings import ClickHouseSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, RowInserter, clickhouse_client

ATTRIBUTIONS_TABLE = "pull_request_attributions"
ATTRIBUTION_COLUMNS = (
    "repo_id",
    "repo",
    "pull_request",
    "label",
    "agent",
    "rule_kind",
    "rule_value",
    "confidence",
    "attributed_at",
)

LATEST_PULL_REQUESTS = """
SELECT
    repo_id,
    argMax(repo, (occurred_at, ingested_at)),
    argMax(payload, (occurred_at, ingested_at))
FROM events
WHERE type = 'pull_request'
  AND (repo_id, JSONExtractUInt(payload, 'number')) IN {keys:Array(Tuple(UInt64, UInt64))}
GROUP BY repo_id, JSONExtractUInt(payload, 'number')
"""

PULL_REQUEST_COMMITS = """
SELECT repo_id, payload
FROM events
WHERE type = 'commit'
  AND (repo_id, JSONExtractUInt(payload, 'pull_request')) IN {keys:Array(Tuple(UInt64, UInt64))}
ORDER BY occurred_at, event_id
LIMIT 1 BY repo_id, JSONExtractUInt(payload, 'pull_request'), JSONExtractString(payload, 'sha')
"""

AttributionRow = tuple[int, str, int, str, str | None, str | None, str | None, str | None, datetime]


def attribution_row(result: AttributedPullRequest) -> AttributionRow:
    """The `pull_request_attributions` row for a result, in `ATTRIBUTION_COLUMNS` order."""
    attribution = result.attribution
    rule = attribution.rule
    return (
        result.repo_id,
        result.repo,
        result.number,
        attribution.label.value,
        attribution.agent,
        rule.kind.value if rule else None,
        rule.value if rule else None,
        rule.confidence.value if rule else None,
        result.attributed_at,
    )


class QueryRows(Protocol):
    @property
    def result_rows(self) -> Sequence[Sequence[Any]]: ...


class RowQuerier(Protocol):
    async def query(self, query: str, parameters: dict[str, Any]) -> QueryRows: ...


class ClickHousePullRequestHistories:
    """Reads pull request histories from the `events` table, ignoring duplicate events."""

    def __init__(self, client: RowQuerier) -> None:
        self._client = client

    async def load(self, keys: Collection[PullRequestKey]) -> Sequence[PullRequestHistory]:
        if not keys:
            return []
        parameters = {"keys": [(key.repo_id, key.number) for key in keys]}
        snapshots = await self._client.query(LATEST_PULL_REQUESTS, parameters)
        linked = await self._client.query(PULL_REQUEST_COMMITS, parameters)
        commits: defaultdict[PullRequestKey, list[Commit]] = defaultdict(list)
        for repo_id, payload in linked.result_rows:
            commit = Commit.model_validate_json(payload)
            if commit.pull_request is not None:
                commits[PullRequestKey(repo_id, commit.pull_request)].append(commit)
        histories = []
        for repo_id, repo, payload in snapshots.result_rows:
            pull_request = PullRequest.model_validate_json(payload)
            key = PullRequestKey(repo_id, pull_request.number)
            histories.append(PullRequestHistory(repo_id, repo, pull_request, tuple(commits[key])))
        return histories


class ClickHouseAttributionStore:
    """Attribution store writing each batch to `pull_request_attributions` in one insert."""

    def __init__(self, client: RowInserter) -> None:
        self._client = client

    async def write(self, results: Sequence[AttributedPullRequest]) -> None:
        if not results:
            return
        rows = [attribution_row(result) for result in results]
        await self._client.insert(ATTRIBUTIONS_TABLE, rows, column_names=ATTRIBUTION_COLUMNS)


@asynccontextmanager
async def clickhouse_attributor(
    settings: ClickHouseSettings, engine: AttributionEngine
) -> AsyncIterator[PullRequestAttributor]:
    """A pull request attributor on the configured ClickHouse database, open for the block."""
    async with clickhouse_client(settings) as client:
        yield PullRequestAttributor(
            ClickHouseEventStore(client),
            ClickHousePullRequestHistories(client),
            engine,
            ClickHouseAttributionStore(client),
            partial(datetime.now, UTC),
        )
