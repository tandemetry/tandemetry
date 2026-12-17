import asyncio
import logging
from collections.abc import Sequence
from datetime import timedelta

import pytest
from opentelemetry.trace import NoOpTracer, SpanKind, StatusCode

from tandemetry.events.envelope import Event
from tandemetry.events.kafka import KafkaRepositoryPublisher
from tandemetry.events.ports import Record
from tandemetry.ingest.github.normalizer import WebhookNormalizer
from tandemetry.ingest.github.ports import (
    GitHubApiError,
    GitHubNotFoundError,
    GitHubRateLimitedError,
)
from tandemetry.ingest.github.rest import PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.retry import GitHubRetry, GitHubStalledError
from tandemetry.ingest.github.worker import NormalizerWorker
from tandemetry.observability.tracing import trace_headers
from tests.fakes import (
    AdvancingClock,
    FakeEventPublisher,
    FakeMetrics,
    FakeSender,
    RecordedSpans,
    Sleeps,
    TickingStopwatch,
)
from tests.ingest.github.support import NOW, RETRY, Payload, RawFactory


class FakeBatchSource:
    def __init__(self, records: Sequence[Record]) -> None:
        self._records = records
        self.commits = 0

    async def next_batch(self) -> Sequence[Record]:
        return self._records

    async def commit(self) -> None:
        self.commits += 1


class ScriptedApi:
    def __init__(self, *failures: GitHubApiError) -> None:
        self._failures = list(failures)
        self.calls = 0

    async def pull_request_files(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestFile]:
        return []

    async def pull_request_commits(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestCommit]:
        self.calls += 1
        if self._failures:
            raise self._failures.pop(0)
        return []


def record(value: bytes, offset: int = 0) -> Record:
    return Record("raw.github", 0, offset, value)


def run_once(
    records: Sequence[Record], api: ScriptedApi, sleeps: Sleeps | None = None
) -> tuple[int, FakeBatchSource, FakeEventPublisher]:
    source, publisher = FakeBatchSource(records), FakeEventPublisher()
    retry = GitHubRetry(RETRY, FakeMetrics(), sleeps or Sleeps(), lambda: NOW)
    worker = NormalizerWorker(
        source, WebhookNormalizer(api), publisher, retry, FakeMetrics(), NoOpTracer()
    )
    return asyncio.run(worker.run_once()), source, publisher


@pytest.fixture
def opened(make_raw: RawFactory, pull_request_payload: Payload) -> Record:
    return record(make_raw("pull_request", pull_request_payload).model_dump_json().encode())


def test_events_of_every_delivery_are_published_before_one_commit(
    make_raw: RawFactory, opened: Record, review_payload: Payload
) -> None:
    review = record(make_raw("pull_request_review", review_payload).model_dump_json().encode(), 1)
    published, source, publisher = run_once([opened, review], ScriptedApi())
    assert published == len(publisher.published) == 2
    assert source.commits == 1


def test_empty_batch_commits_nothing() -> None:
    assert run_once([], ScriptedApi())[1].commits == 0


def test_invalid_raw_record_is_skipped_without_logging_its_value(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        published, source, _ = run_once([record(b'{"body": "customer text"}')], ScriptedApi())
    assert (published, source.commits) == (0, 1)
    assert "raw.github[0]@0" in caplog.text
    assert "customer text" not in caplog.text


def test_invalid_delivery_is_skipped(make_raw: RawFactory, ping_payload: Payload) -> None:
    broken = record(make_raw("pull_request", ping_payload).model_dump_json().encode())
    published, source, _ = run_once([broken], ScriptedApi())
    assert (published, source.commits) == (0, 1)


def test_vanished_pull_request_is_skipped(opened: Record) -> None:
    published, source, _ = run_once([opened], ScriptedApi(GitHubNotFoundError("gone")))
    assert (published, source.commits) == (0, 1)


def test_rate_limit_is_waited_out_then_retried(opened: Record) -> None:
    sleeps = Sleeps()
    api = ScriptedApi(GitHubRateLimitedError(NOW + timedelta(seconds=90)))
    published, _, _ = run_once([opened], api, sleeps)
    assert (published, api.calls, sleeps.waits) == (1, 2, [90.0])


def test_other_api_failure_stops_without_commit(opened: Record) -> None:
    source, publisher = FakeBatchSource([opened]), FakeEventPublisher()
    api = ScriptedApi(GitHubApiError("HTTP 401"))
    worker = NormalizerWorker(
        source,
        WebhookNormalizer(api),
        publisher,
        GitHubRetry(RETRY, FakeMetrics()),
        FakeMetrics(),
        NoOpTracer(),
    )
    with pytest.raises(GitHubApiError, match="401"):
        asyncio.run(worker.run_once())
    assert (source.commits, publisher.published) == (0, [])


def test_batch_that_outlasts_its_deadline_stops_without_commit(opened: Record) -> None:
    clock = AdvancingClock(NOW)
    rate_limits = (GitHubRateLimitedError(NOW + timedelta(days=1)) for _ in range(3))
    source, publisher = FakeBatchSource([opened, opened]), FakeEventPublisher()
    retry = GitHubRetry(RETRY, FakeMetrics(), clock.sleep, clock)
    worker = NormalizerWorker(
        source,
        WebhookNormalizer(ScriptedApi(*rate_limits)),
        publisher,
        retry,
        FakeMetrics(),
        NoOpTracer(),
    )
    with pytest.raises(GitHubStalledError, match="900s"):
        asyncio.run(worker.run_once())
    assert clock.now == NOW + timedelta(seconds=600)
    assert source.commits == 0


def test_each_batch_reports_rejected_deliveries_but_not_empty_ones(
    make_raw: RawFactory, opened: Record, review_payload: Payload, ping_payload: Payload
) -> None:
    edited = {**review_payload, "action": "edited"}
    records = [
        opened,
        record(make_raw("pull_request_review", edited).model_dump_json().encode(), 1),
        record(make_raw("pull_request", ping_payload).model_dump_json().encode(), 2),
        record(b"not json", 3),
    ]
    metrics = FakeMetrics()
    retry = GitHubRetry(RETRY, FakeMetrics(), Sleeps(), lambda: NOW)
    worker = NormalizerWorker(
        FakeBatchSource(records),
        WebhookNormalizer(ScriptedApi()),
        FakeEventPublisher(),
        retry,
        metrics,
        NoOpTracer(),
        TickingStopwatch(2.0),
    )
    asyncio.run(worker.run_once())
    assert metrics.batches == [(4, 2, 2.0)]


def traced_run(
    records: Sequence[Record], spans: RecordedSpans, api: ScriptedApi | None = None
) -> FakeSender:
    sender = FakeSender()
    publisher = KafkaRepositoryPublisher[Event](
        sender, "events.normalized", FakeMetrics(), spans.tracer
    )
    retry = GitHubRetry(RETRY, FakeMetrics(), Sleeps(), lambda: NOW)
    worker = NormalizerWorker(
        FakeBatchSource(records),
        WebhookNormalizer(api or ScriptedApi()),
        publisher,
        retry,
        FakeMetrics(),
        spans.tracer,
    )
    asyncio.run(worker.run_once())
    return sender


def test_a_record_continues_its_producers_trace_and_hands_it_to_every_event(
    opened: Record,
) -> None:
    spans = RecordedSpans()
    with spans.tracer.start_as_current_span("send raw.github"):
        headers = tuple(trace_headers())
    sender = traced_run([Record("raw.github", 3, 42, opened.value, headers)], spans)
    upstream = spans.one("send raw.github")
    process, normalize = spans.one("process raw.github"), spans.one("normalize")
    assert process.kind == SpanKind.CONSUMER
    assert process.parent is not None
    assert (process.parent.trace_id, process.parent.span_id, process.parent.is_remote) == (
        upstream.context.trace_id,
        upstream.context.span_id,
        True,
    )
    assert process.attributes == {
        "messaging.system": "kafka",
        "messaging.destination.name": "raw.github",
        "messaging.operation.type": "process",
        "messaging.destination.partition.id": "3",
        "messaging.kafka.offset": 42,
    }
    assert normalize.parent == process.context
    assert normalize.attributes == {
        "github.event": "pull_request",
        "github.delivery": "72d3162e-cc78-11e3-81ab-4c9367dc0958",
    }
    sends = spans.named("send events.normalized")
    assert len(sends) == len(sender.sent) > 0
    assert all(send.parent == process.context for send in sends)
    trace_id = f"{upstream.context.trace_id:032x}"
    assert all(
        dict(sent[3])["traceparent"].split(b"-")[1] == trace_id.encode() for sent in sender.sent
    )


def test_a_record_with_a_broken_trace_context_starts_its_own_trace(opened: Record) -> None:
    spans = RecordedSpans()
    broken = (("traceparent", b"not-a-trace"), ("tracestate", None))
    sender = traced_run([Record("raw.github", 0, 0, opened.value, broken)], spans)
    assert spans.one("process raw.github").parent is None
    assert sender.sent


def test_each_record_of_a_batch_keeps_its_own_trace(opened: Record) -> None:
    spans = RecordedSpans()
    with spans.tracer.start_as_current_span("send raw.github"):
        headers = tuple(trace_headers())
    traced = Record("raw.github", 0, 0, opened.value, headers)
    untraced = Record("raw.github", 0, 1, opened.value)
    sender = traced_run([traced, untraced], spans)
    first, second = spans.named("process raw.github")
    assert first.parent is not None
    assert second.parent is None
    assert second.context.trace_id != first.context.trace_id
    trace_ids = {dict(sent[3])["traceparent"].split(b"-")[1] for sent in sender.sent}
    assert trace_ids == {
        f"{first.context.trace_id:032x}".encode(),
        f"{second.context.trace_id:032x}".encode(),
    }


def test_a_failure_marks_the_span_by_type_without_its_message(opened: Record) -> None:
    spans = RecordedSpans()
    gone = GitHubNotFoundError("GET /repos/acme/secret/pulls/1/commits: HTTP 404")
    traced_run([opened], spans, ScriptedApi(gone))
    normalize = spans.one("normalize")
    assert normalize.status.status_code == StatusCode.ERROR
    assert normalize.attributes is not None
    assert normalize.attributes["error.type"] == "GitHubNotFoundError"
    for span in spans.named("normalize") + spans.named("process raw.github"):
        assert span.events == ()
        assert "acme" not in f"{span.status.description}{span.attributes}"
