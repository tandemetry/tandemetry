import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from tandemetry.attribution.catalog import Confidence, Signal, SignalKind
from tandemetry.attribution.engine import Attribution, AttributionLabel
from tandemetry.attribution.pipeline import (
    AttributedPullRequest,
    PullRequestHistory,
    PullRequestKey,
)
from tandemetry.storage.clickhouse_attribution import (
    ATTRIBUTION_COLUMNS,
    ATTRIBUTIONS_TABLE,
    LATEST_PULL_REQUESTS,
    PULL_REQUEST_COMMITS,
    ClickHouseAttributionStore,
    ClickHousePullRequestHistories,
    attribution_row,
)
from tests.builders import PULL_REQUEST, commit
from tests.storage.fakes import FakeInserter

ATTRIBUTED_AT = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
CLAUDE_TRAILER_SIGNAL = Signal(
    kind=SignalKind.COMMIT_TRAILER, value="noreply@anthropic.com", confidence=Confidence.HIGH
)


@dataclass(frozen=True)
class Rows:
    result_rows: Sequence[Sequence[Any]]
    column_names: Sequence[str] = ()


class FakeQuerier:
    def __init__(self, answers: dict[str, Sequence[Sequence[Any]]]) -> None:
        self._answers = answers
        self.queries: list[tuple[str, dict[str, Any]]] = []

    async def query(self, query: str, parameters: dict[str, Any]) -> Rows:
        self.queries.append((query, parameters))
        return Rows(self._answers[query])


def result(attribution: Attribution) -> AttributedPullRequest:
    return AttributedPullRequest(1296269, "acme/widgets", 7, attribution, ATTRIBUTED_AT)


def test_histories_join_each_pull_request_with_its_commits() -> None:
    querier = FakeQuerier(
        {
            LATEST_PULL_REQUESTS: [(1296269, "acme/widgets", PULL_REQUEST.model_dump_json())],
            PULL_REQUEST_COMMITS: [
                (1296269, commit(1).model_dump_json()),
                (1296269, commit(2, pull_request=8).model_dump_json()),
                (42, commit(3).model_dump_json()),
                (1296269, commit(4).model_dump_json()),
            ],
        }
    )
    histories = asyncio.run(
        ClickHousePullRequestHistories(querier).load(
            [PullRequestKey(1296269, 7), PullRequestKey(1296269, 8)]
        )
    )
    assert histories == [
        PullRequestHistory(1296269, "acme/widgets", PULL_REQUEST, (commit(1), commit(4)))
    ]
    assert [parameters for _, parameters in querier.queries] == [
        {"keys": [(1296269, 7), (1296269, 8)]}
    ] * 2


def test_histories_without_keys_make_no_query() -> None:
    querier = FakeQuerier({})
    assert asyncio.run(ClickHousePullRequestHistories(querier).load([])) == []
    assert querier.queries == []


def test_store_writes_a_batch_in_one_insert() -> None:
    inserter = FakeInserter()
    human = result(Attribution(label=AttributionLabel.HUMAN))
    asyncio.run(ClickHouseAttributionStore(inserter).write([human, human]))
    assert inserter.inserts == [
        (ATTRIBUTIONS_TABLE, [attribution_row(human)] * 2, ATTRIBUTION_COLUMNS)
    ]


def test_store_skips_an_empty_batch() -> None:
    inserter = FakeInserter()
    asyncio.run(ClickHouseAttributionStore(inserter).write([]))
    assert inserter.inserts == []


def test_agent_row_carries_the_deciding_rule() -> None:
    agent = Attribution(
        label=AttributionLabel.MIXED, agent="Claude Code", rule=CLAUDE_TRAILER_SIGNAL
    )
    assert dict(zip(ATTRIBUTION_COLUMNS, attribution_row(result(agent)), strict=True)) == {
        "repo_id": 1296269,
        "repo": "acme/widgets",
        "pull_request": 7,
        "label": "mixed",
        "agent": "Claude Code",
        "rule_kind": "commit_trailer",
        "rule_value": "noreply@anthropic.com",
        "confidence": "high",
        "attributed_at": ATTRIBUTED_AT,
    }


def test_human_row_has_no_agent_or_rule() -> None:
    row = attribution_row(result(Attribution(label=AttributionLabel.HUMAN)))
    assert row[3:8] == ("human", None, None, None, None)
