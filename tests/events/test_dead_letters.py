import asyncio
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest
from aiokafka.structs import TopicPartition
from opentelemetry.trace import NoOpTracer

from tandemetry.events.dead_letters import (
    MAX_ERROR_LENGTH,
    DeadLetter,
    DeadLetterReason,
    DeadLetterReplay,
    dead_letter_headers,
)
from tandemetry.events.kafka import (
    ConsumedMessage,
    KafkaDeadLetterQueue,
    KafkaDeadLetterSource,
    KafkaRecordPublisher,
)
from tandemetry.events.ports import Record
from tests.events.test_kafka import Message
from tests.fakes import FakeMetrics, FakeSender

NOW = datetime(2026, 12, 24, 9, 0, tzinfo=UTC)
HEADERS = (("traceparent", b"00-a-b-01"), ("empty", None))
FAILED = Record("raw.github", 2, 41, b"body", HEADERS, b"7")
LETTER = DeadLetter(FAILED, DeadLetterReason.NOT_FOUND, "HTTP 404")
PARTITION = TopicPartition("raw.github.dlq", 0)


def test_a_dead_letter_keeps_the_record_and_adds_why_it_failed() -> None:
    sender, metrics = FakeSender(), FakeMetrics()
    queue = KafkaDeadLetterQueue(
        sender, "raw.github.dlq", "normalizer", metrics, NoOpTracer(), lambda: NOW
    )
    asyncio.run(queue.put(LETTER))
    [(topic, value, key, headers)] = sender.sent
    assert (topic, value, key) == ("raw.github.dlq", b"body", b"7")
    assert list(headers) == [
        *FAILED.headers,
        ("tandemetry-dlq-reason", b"not_found"),
        ("tandemetry-dlq-error", b"HTTP 404"),
        ("tandemetry-dlq-group", b"normalizer"),
        ("tandemetry-dlq-topic", b"raw.github"),
        ("tandemetry-dlq-partition", b"2"),
        ("tandemetry-dlq-offset", b"41"),
        ("tandemetry-dlq-failed-at", b"2026-12-24T09:00:00+00:00"),
    ]
    assert metrics.published_to == ["raw.github.dlq"]


def test_a_long_error_is_cut_so_the_record_still_fits_the_topic() -> None:
    letter = DeadLetter(FAILED, DeadLetterReason.INVALID_WEBHOOK, "x" * 100_000)
    error = dict(dead_letter_headers(letter, "normalizer", NOW))["tandemetry-dlq-error"]
    assert error == b"x" * MAX_ERROR_LENGTH


def test_a_replayed_record_is_the_one_that_failed() -> None:
    sender = FakeSender()
    letter = Record(
        "raw.github.dlq", 0, 0, b"body", tuple(dead_letter_headers(LETTER, "normalizer", NOW)), b"7"
    )
    publisher = KafkaRecordPublisher(sender, "raw.github", FakeMetrics(), NoOpTracer())
    asyncio.run(publisher.publish(letter))
    assert sender.sent == [("raw.github", b"body", b"7", list(FAILED.headers))]


class FakeBoundedFetcher:
    def __init__(self, batches: Sequence[Sequence[ConsumedMessage]]) -> None:
        self._batches = list(batches)
        self._position = 0
        self.committed: list[dict[TopicPartition, int]] = []

    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> Mapping[TopicPartition, Sequence[ConsumedMessage]]:
        messages = self._batches.pop(0)
        if messages:
            self._position = messages[-1].offset + 1
        return {PARTITION: messages}

    async def position(self, partition: TopicPartition) -> int:
        return self._position

    async def commit(self, offsets: Mapping[TopicPartition, int]) -> None:
        self.committed.append(dict(offsets))


def letters(*offsets: int) -> list[ConsumedMessage]:
    return [Message(PARTITION.topic, PARTITION.partition, offset, b"x") for offset in offsets]


class FailingPublisher:
    async def publish(self, record: Record) -> None:
        raise ConnectionError("down")


class RecordingPublisher:
    def __init__(self) -> None:
        self.offsets: list[int] = []

    async def publish(self, record: Record) -> None:
        self.offsets.append(record.offset)


def source_until(end: int, fetcher: FakeBoundedFetcher) -> KafkaDeadLetterSource:
    return KafkaDeadLetterSource(fetcher, {PARTITION: end}, timeout_ms=10, max_records=10)


def test_replay_stops_at_the_end_seen_at_the_start() -> None:
    fetcher = FakeBoundedFetcher([letters(0, 1), [], letters(2, 3)])
    publisher = RecordingPublisher()
    replayed = asyncio.run(DeadLetterReplay(source_until(3, fetcher), publisher).run())
    assert (replayed, publisher.offsets) == (3, [0, 1, 2])
    assert fetcher.committed == [{PARTITION: 2}, {PARTITION: 3}]


def test_replay_of_an_empty_topic_fetches_nothing() -> None:
    replay = DeadLetterReplay(source_until(0, FakeBoundedFetcher([])), RecordingPublisher())
    assert asyncio.run(replay.run()) == 0


def test_a_failed_replay_commits_nothing() -> None:
    fetcher = FakeBoundedFetcher([letters(0)])
    with pytest.raises(ConnectionError):
        asyncio.run(DeadLetterReplay(source_until(1, fetcher), FailingPublisher()).run())
    assert fetcher.committed == []


def rejected_by(group: str, offset: int, source_offset: int) -> ConsumedMessage:
    record = Record("events.normalized", 1, source_offset, b"x")
    letter = DeadLetter(record, DeadLetterReason.INVALID_RECORD, "json_invalid")
    return Message(
        PARTITION.topic, PARTITION.partition, offset, b"x", dead_letter_headers(letter, group, NOW)
    )


def test_a_record_rejected_by_two_groups_is_replayed_once_so_copies_do_not_multiply() -> None:
    fetcher = FakeBoundedFetcher(
        [
            [rejected_by("clickhouse", 0, 5), rejected_by("clickhouse", 1, 6)],
            [rejected_by("attribution", 2, 5), rejected_by("attribution", 3, 6)],
        ]
    )
    publisher = RecordingPublisher()
    replayed = asyncio.run(DeadLetterReplay(source_until(4, fetcher), publisher).run())
    assert (replayed, publisher.offsets) == (2, [0, 1])
    assert fetcher.committed[-1] == {PARTITION: 4}
