import asyncio
from collections.abc import Collection, Sequence
from datetime import UTC, datetime

import pytest

from tandemetry.attribution.catalog import SignatureCatalogLoader
from tandemetry.attribution.engine import AttributionEngine, AttributionLabel
from tandemetry.attribution.pipeline import (
    AttributedPullRequest,
    PullRequestAttributor,
    PullRequestHistory,
    PullRequestKey,
)
from tandemetry.events.envelope import Event, EventPayload, Source
from tandemetry.events.payloads import (
    CheckConclusion,
    CheckRun,
    Commit,
    PullRequest,
    PullRequestAction,
    Review,
)

REPO_ID = 1296269
OCCURRED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
ATTRIBUTED_AT = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
CLAUDE_TRAILER = "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
PULL_REQUEST = PullRequest(
    number=7,
    action=PullRequestAction.OPENED,
    author="octocat",
    body="Fixes a bug.",
    head_branch="fix/login",
    labels=(),
)


def commit(sha: int, pull_request: int | None = 7, message: str = "Fix the bug") -> Commit:
    return Commit(
        sha=f"{sha:040x}",
        pull_request=pull_request,
        author_login="octocat",
        author_email="dev@example.com",
        message=message,
    )


def event(payload: EventPayload) -> Event:
    return Event.create(Source.GITHUB, REPO_ID, "acme/widgets", OCCURRED_AT, payload)


class FakeEventSink:
    def __init__(self) -> None:
        self.stored: list[Event] = []

    async def write(self, events: Sequence[Event]) -> None:
        self.stored.extend(events)


class FakeHistories:
    def __init__(self, sink: FakeEventSink, histories: Sequence[PullRequestHistory]) -> None:
        self._sink = sink
        self._histories = histories
        self.loads: list[tuple[set[PullRequestKey], int]] = []

    async def load(self, keys: Collection[PullRequestKey]) -> Sequence[PullRequestHistory]:
        self.loads.append((set(keys), len(self._sink.stored)))
        return [
            history
            for history in self._histories
            if PullRequestKey(history.repo_id, history.pull_request.number) in keys
        ]


class FakeAttributionStore:
    def __init__(self) -> None:
        self.written: list[AttributedPullRequest] = []

    async def write(self, results: Sequence[AttributedPullRequest]) -> None:
        self.written.extend(results)


class FailingAttributionStore:
    async def write(self, results: Sequence[AttributedPullRequest]) -> None:
        raise ConnectionError("ClickHouse is down")


def history(*commits: Commit) -> PullRequestHistory:
    return PullRequestHistory(REPO_ID, "acme/widgets", PULL_REQUEST, commits)


def attributor(
    histories: Sequence[PullRequestHistory],
) -> tuple[PullRequestAttributor, FakeEventSink, FakeHistories, FakeAttributionStore]:
    sink = FakeEventSink()
    loader = FakeHistories(sink, histories)
    store = FakeAttributionStore()
    engine = AttributionEngine([SignatureCatalogLoader().load()])
    return (
        PullRequestAttributor(sink, loader, engine, store, lambda: ATTRIBUTED_AT),
        sink,
        loader,
        store,
    )


def test_events_are_stored_before_histories_are_read() -> None:
    attribute, sink, loader, _ = attributor([history()])
    events = [event(PULL_REQUEST), event(commit(1))]
    asyncio.run(attribute.write(events))
    assert sink.stored == events
    assert loader.loads == [({PullRequestKey(REPO_ID, 7)}, 2)]


def test_a_late_agent_commit_re_attributes_its_pull_request() -> None:
    agent_commit = commit(2, message=f"Fix the bug\n\n{CLAUDE_TRAILER}\n")
    attribute, _, _, store = attributor([history(commit(1), agent_commit)])
    asyncio.run(attribute.write([event(agent_commit)]))
    [result] = store.written
    assert (result.repo_id, result.repo, result.number) == (REPO_ID, "acme/widgets", 7)
    assert result.attribution.label is AttributionLabel.MIXED
    assert result.attribution.agent == "Claude Code"
    assert result.attributed_at == ATTRIBUTED_AT


def test_each_touched_pull_request_gets_one_row_with_the_batch_time() -> None:
    other = PullRequest(
        number=8,
        action=PullRequestAction.OPENED,
        author="octocat",
        body="Adds a feature.",
        head_branch="feat/x",
        labels=(),
    )
    histories = [history(), PullRequestHistory(REPO_ID, "acme/widgets", other, ())]
    attribute, _, _, store = attributor(histories)
    asyncio.run(attribute.write([event(PULL_REQUEST), event(commit(1)), event(commit(2, 8))]))
    assert sorted(result.number for result in store.written) == [7, 8]
    assert {result.attributed_at for result in store.written} == {ATTRIBUTED_AT}


def test_a_pull_request_without_signals_is_human() -> None:
    attribute, _, _, store = attributor([history(commit(1))])
    asyncio.run(attribute.write([event(PULL_REQUEST)]))
    [result] = store.written
    assert result.attribution.label is AttributionLabel.HUMAN
    assert result.attribution.agent is None
    assert result.attribution.rule is None


def test_events_that_touch_no_pull_request_read_and_write_nothing() -> None:
    attribute, sink, loader, store = attributor([history()])
    events = [
        event(commit(1, pull_request=None)),
        event(Review(review_id=1, pull_request=7, reviewer="octocat")),
        event(
            CheckRun(
                check_run_id=1,
                name="ci",
                head_sha=f"{1:040x}",
                conclusion=CheckConclusion.SUCCESS,
            )
        ),
    ]
    asyncio.run(attribute.write(events))
    assert sink.stored == events
    assert loader.loads == []
    assert store.written == []


def test_a_pull_request_without_a_snapshot_is_skipped() -> None:
    attribute, _, loader, store = attributor([])
    asyncio.run(attribute.write([event(commit(1, pull_request=8))]))
    assert loader.loads == [({PullRequestKey(REPO_ID, 8)}, 1)]
    assert store.written == []


def test_a_failed_write_of_attributions_propagates() -> None:
    sink = FakeEventSink()
    engine = AttributionEngine([SignatureCatalogLoader().load()])
    attribute = PullRequestAttributor(
        sink,
        FakeHistories(sink, [history()]),
        engine,
        FailingAttributionStore(),
        lambda: ATTRIBUTED_AT,
    )
    with pytest.raises(ConnectionError):
        asyncio.run(attribute.write([event(PULL_REQUEST)]))
