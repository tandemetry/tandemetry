import asyncio
import logging
from collections.abc import Sequence

import pytest
from opentelemetry.trace import NoOpTracer, SpanKind, StatusCode

from tandemetry.events.consumer import EventConsumer
from tandemetry.events.dead_letters import DeadLetterReason
from tandemetry.events.envelope import Event
from tandemetry.events.ports import Record
from tandemetry.observability.tracing import trace_headers
from tests.fakes import FakeDeadLetters, FakeMetrics, RecordedSpans, TickingStopwatch

INVALID_PAYLOAD = b'{"event_id": "secret-looking-payload"}'


class SourceExhaustedError(Exception):
    pass


class FakeBatchSource:
    def __init__(self, *batches: Sequence[Record]) -> None:
        self._batches = list(batches)
        self.commits = 0

    async def next_batch(self) -> Sequence[Record]:
        if not self._batches:
            raise SourceExhaustedError
        return self._batches.pop(0)

    async def commit(self) -> None:
        self.commits += 1


class FakeSink:
    def __init__(self, failure: Exception | None = None) -> None:
        self.writes: list[list[Event]] = []
        self._failure = failure

    async def write(self, events: Sequence[Event]) -> None:
        if self._failure is not None:
            raise self._failure
        self.writes.append(list(events))


def record(value: bytes, offset: int = 0) -> Record:
    return Record("events.normalized", 2, offset, value)


def valid(event: Event, offset: int = 0) -> Record:
    return record(event.model_dump_json().encode(), offset)


def quiet_consumer(source: FakeBatchSource, sink: FakeSink) -> EventConsumer:
    return EventConsumer(source, sink, FakeDeadLetters(), FakeMetrics(), NoOpTracer())


def test_valid_batch_is_written_then_committed(event: Event) -> None:
    source, sink = FakeBatchSource([valid(event), valid(event, 1)]), FakeSink()
    written = asyncio.run(quiet_consumer(source, sink).run_once())
    assert written == 2
    assert sink.writes == [[event, event]]
    assert source.commits == 1


def test_invalid_message_is_logged_and_skipped(
    event: Event, caplog: pytest.LogCaptureFixture
) -> None:
    source, sink = FakeBatchSource([valid(event), record(INVALID_PAYLOAD, 7)]), FakeSink()
    with caplog.at_level(logging.WARNING):
        written = asyncio.run(quiet_consumer(source, sink).run_once())
    assert written == 1
    assert sink.writes == [[event]]
    assert source.commits == 1
    assert "invalid event at events.normalized[2]@7" in caplog.text
    assert "secret-looking-payload" not in caplog.text


def test_sink_failure_propagates_without_commit(event: Event) -> None:
    source, sink = FakeBatchSource([valid(event)]), FakeSink(failure=ConnectionError("down"))
    with pytest.raises(ConnectionError):
        asyncio.run(quiet_consumer(source, sink).run_once())
    assert source.commits == 0


def test_batch_of_only_invalid_messages_is_committed() -> None:
    source, sink = FakeBatchSource([record(b"not json"), record(b"")]), FakeSink()
    written = asyncio.run(quiet_consumer(source, sink).run_once())
    assert written == 0
    assert sink.writes == [[]]
    assert source.commits == 1


def test_empty_batch_is_not_committed() -> None:
    source, sink = FakeBatchSource([]), FakeSink()
    assert asyncio.run(quiet_consumer(source, sink).run_once()) == 0
    assert sink.writes == []
    assert source.commits == 0


def test_run_processes_batches_until_the_source_fails(event: Event) -> None:
    source, sink = FakeBatchSource([valid(event)], [], [valid(event, 1)]), FakeSink()
    with pytest.raises(SourceExhaustedError):
        asyncio.run(quiet_consumer(source, sink).run())
    assert sink.writes == [[event], [event]]
    assert source.commits == 2


def test_each_batch_reports_its_records_rejections_and_duration(event: Event) -> None:
    source, sink, metrics = (
        FakeBatchSource([valid(event), record(b"x", 1)]),
        FakeSink(),
        FakeMetrics(),
    )
    asyncio.run(
        EventConsumer(
            source, sink, FakeDeadLetters(), metrics, NoOpTracer(), TickingStopwatch(0.25)
        ).run_once()
    )
    assert metrics.batches == [(2, 1, 0.25)]


def test_empty_polls_and_failed_batches_report_nothing(event: Event) -> None:
    metrics = FakeMetrics()
    asyncio.run(
        EventConsumer(
            FakeBatchSource([]), FakeSink(), FakeDeadLetters(), metrics, NoOpTracer()
        ).run_once()
    )
    failing = FakeSink(failure=ConnectionError("down"))
    with pytest.raises(ConnectionError):
        asyncio.run(
            EventConsumer(
                FakeBatchSource([valid(event)]), failing, FakeDeadLetters(), metrics, NoOpTracer()
            ).run_once()
        )
    assert metrics.batches == []


def traced(event: Event, offset: int, spans: RecordedSpans) -> Record:
    with spans.tracer.start_as_current_span(f"send {offset}"):
        headers = tuple(trace_headers())
    return Record("events.normalized", 2, offset, event.model_dump_json().encode(), headers)


def test_a_batch_is_one_new_trace_linked_to_the_trace_of_every_record(event: Event) -> None:
    spans = RecordedSpans()
    records = [traced(event, 0, spans), record(b"x", 1), traced(event, 2, spans)]
    asyncio.run(
        EventConsumer(
            FakeBatchSource(records), FakeSink(), FakeDeadLetters(), FakeMetrics(), spans.tracer
        ).run_once()
    )
    batch, write = spans.one("process events.normalized"), spans.one("write")
    assert (batch.kind, batch.parent) == (SpanKind.CONSUMER, None)
    assert [(link.context.span_id, link.context.is_remote) for link in batch.links] == [
        (spans.one("send 0").context.span_id, True),
        (spans.one("send 2").context.span_id, True),
    ]
    assert batch.attributes == {
        "messaging.system": "kafka",
        "messaging.destination.name": "events.normalized",
        "messaging.operation.type": "process",
        "messaging.batch.message_count": 3,
        "tandemetry.batch.rejected_count": 1,
    }
    assert write.parent == batch.context


def test_each_batch_starts_its_own_trace(event: Event) -> None:
    spans = RecordedSpans()
    source = FakeBatchSource([valid(event)], [valid(event, 1)])
    consumer = EventConsumer(source, FakeSink(), FakeDeadLetters(), FakeMetrics(), spans.tracer)
    asyncio.run(consumer.run_once())
    asyncio.run(consumer.run_once())
    first, second = spans.named("process events.normalized")
    assert first.context.trace_id != second.context.trace_id


def test_a_failed_write_marks_the_batch_by_type_without_its_message(event: Event) -> None:
    spans = RecordedSpans()
    sink = FakeSink(failure=ConnectionError("clickhouse.internal.example refused"))
    consumer = EventConsumer(
        FakeBatchSource([valid(event)]), sink, FakeDeadLetters(), FakeMetrics(), spans.tracer
    )
    with pytest.raises(ConnectionError):
        asyncio.run(consumer.run_once())
    for span in (spans.one("write"), spans.one("process events.normalized")):
        assert span.attributes is not None
        assert (span.status.status_code, span.attributes["error.type"], span.events) == (
            StatusCode.ERROR,
            "ConnectionError",
            (),
        )


def test_an_invalid_message_is_dead_lettered_without_its_value_in_the_error(event: Event) -> None:
    invalid, dead_letters = record(INVALID_PAYLOAD, 7), FakeDeadLetters()
    source = FakeBatchSource([valid(event), invalid])
    asyncio.run(
        EventConsumer(source, FakeSink(), dead_letters, FakeMetrics(), NoOpTracer()).run_once()
    )
    [letter] = dead_letters.letters
    assert (letter.record, letter.reason) == (invalid, DeadLetterReason.INVALID_RECORD)
    assert "secret-looking-payload" not in letter.error


def test_a_failed_write_dead_letters_nothing_so_retries_add_no_copies(event: Event) -> None:
    dead_letters = FakeDeadLetters()
    source = FakeBatchSource([record(b"x"), valid(event)])
    sink = FakeSink(failure=ConnectionError("down"))
    with pytest.raises(ConnectionError):
        asyncio.run(
            EventConsumer(source, sink, dead_letters, FakeMetrics(), NoOpTracer()).run_once()
        )
    assert dead_letters.letters == []


def test_a_dead_letter_that_cannot_be_kept_stops_without_commit() -> None:
    source, dead_letters = FakeBatchSource([record(b"x")]), FakeDeadLetters(ConnectionError("down"))
    with pytest.raises(ConnectionError):
        asyncio.run(
            EventConsumer(source, FakeSink(), dead_letters, FakeMetrics(), NoOpTracer()).run_once()
        )
    assert source.commits == 0
