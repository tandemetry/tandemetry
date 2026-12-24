import asyncio
import uuid
from collections.abc import Sequence

import pytest
from opentelemetry.trace import NoOpTracer

from tandemetry.cli.base import Cli
from tandemetry.cli.dead_letters import ReplayDeadLettersCommand
from tandemetry.events.consumer import EventConsumer
from tandemetry.events.envelope import Event
from tandemetry.events.kafka import (
    kafka_batch_source,
    kafka_dead_letter_source,
    kafka_event_dead_letters,
    kafka_producer,
)
from tandemetry.events.ports import Record
from tandemetry.settings import KafkaSettings
from tests.conftest import KafkaBroker
from tests.fakes import FakeMetrics

pytestmark = pytest.mark.integration

RECEIVE_TIMEOUT_SECONDS = 30
REPLAY = ["replay-dead-letters", "events"]


class NullSink:
    async def write(self, events: Sequence[Event]) -> None:
        return None


def create_topic(broker: KafkaBroker, topic: str, *config: str) -> None:
    created = broker.container.exec(
        [
            "/opt/kafka/bin/kafka-topics.sh",
            *("--bootstrap-server", "localhost:9092", "--create", "--topic", topic, *config),
        ]
    )
    assert created.exit_code == 0, created.output


@pytest.fixture
def dead_letter_settings(kafka_settings: KafkaSettings) -> KafkaSettings:
    return kafka_settings.model_copy(
        update={
            "replay_group": f"replay-{uuid.uuid4().hex}",
            "poll_timeout_ms": 200,
        }
    )


async def send(settings: KafkaSettings, value: bytes) -> None:
    async with kafka_producer(settings, settings.events_topic) as producer:
        await producer.send_and_wait(
            settings.events_topic, value=value, key=b"7", headers=[("origin", b"test")]
        )


async def consume_one_batch(settings: KafkaSettings) -> None:
    metrics, tracer = FakeMetrics(), NoOpTracer()
    async with (
        kafka_event_dead_letters(settings, metrics, tracer) as dead_letters,
        kafka_batch_source(settings, metrics) as source,
        asyncio.timeout(RECEIVE_TIMEOUT_SECONDS),
    ):
        consumer = EventConsumer(source, NullSink(), dead_letters, metrics, tracer)
        while not metrics.batches:
            await consumer.run_once()


async def waiting(settings: KafkaSettings) -> Sequence[Record]:
    async with kafka_dead_letter_source(settings, settings.events_dead_letter_topic) as source:
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            return await source.next_batch()


async def next_records(settings: KafkaSettings) -> Sequence[Record]:
    async with kafka_batch_source(settings, FakeMetrics()) as source:
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            while not (records := await source.next_batch()):
                pass
            return records


def replay(settings: KafkaSettings) -> int:
    return Cli("0", {"replay-dead-letters": ReplayDeadLettersCommand(settings, FakeMetrics())}).run(
        REPLAY
    )


def test_a_poison_record_is_set_aside_committed_and_replayed_as_it_was(
    dead_letter_settings: KafkaSettings, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = dead_letter_settings
    asyncio.run(send(settings, b"poison"))
    asyncio.run(consume_one_batch(settings))

    [letter] = asyncio.run(waiting(settings))
    headers = dict(letter.headers)
    assert (letter.key, letter.value, headers["origin"]) == (b"7", b"poison", b"test")
    assert headers["tandemetry-dlq-reason"] == b"invalid_record"
    assert headers["tandemetry-dlq-group"] == settings.consumer_group.encode()

    assert replay(settings) == 0
    assert "replayed 1 records" in capsys.readouterr().out
    [replayed] = asyncio.run(next_records(settings))
    assert (replayed.key, replayed.value) == (b"7", b"poison")
    assert replayed.headers == (("origin", b"test"),)
    assert replayed.offset == 1

    assert replay(settings) == 0
    assert "replayed 0 records" in capsys.readouterr().out


def test_the_largest_record_still_fits_its_dead_letter_topic(
    dead_letter_settings: KafkaSettings, kafka_broker: KafkaBroker
) -> None:
    limit = 200_000
    source, letters = f"small-{uuid.uuid4().hex}", f"small-{uuid.uuid4().hex}.dlq"
    create_topic(kafka_broker, source, "--config", f"max.message.bytes={limit}")
    create_topic(kafka_broker, letters, "--config", f"max.message.bytes={limit + 65_536}")
    settings = dead_letter_settings.model_copy(
        update={
            "events_topic": source,
            "events_dead_letter_topic": letters,
            "max_message_bytes": limit,
        }
    )
    asyncio.run(send(settings, b"x" * (limit - 200)))
    asyncio.run(consume_one_batch(settings))
    assert replay(settings) == 0
    records = asyncio.run(next_records(settings))
    assert [len(record.value) for record in records] == [limit - 200]
