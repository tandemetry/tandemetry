import asyncio
from datetime import timedelta

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient
from opentelemetry.trace import NoOpTracer, get_current_span

from tandemetry.events.envelope import Event
from tandemetry.events.kafka import (
    MissingTopicError,
    kafka_batch_source,
    kafka_event_publisher,
    require_topic,
)
from tandemetry.events.ports import Record
from tandemetry.ingest.github.kafka import kafka_raw_webhook_publisher, kafka_raw_webhook_source
from tandemetry.observability.tracing import context_from
from tandemetry.settings import KafkaSettings
from tests.fakes import FakeMetrics, RecordedSpans

pytestmark = pytest.mark.integration

RECEIVE_TIMEOUT_SECONDS = 30
MISSING_TOPICS = ("events-missing", "raw-missing")


async def publish_and_receive(
    settings: KafkaSettings, events: list[Event]
) -> list[tuple[bytes, bytes, int]]:
    async with kafka_event_publisher(settings, FakeMetrics(), NoOpTracer()) as publisher:
        for event in events:
            await publisher.publish(event)
    consumer = AIOKafkaConsumer(
        settings.events_topic,
        bootstrap_servers=settings.bootstrap_servers,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        received: list[tuple[bytes, bytes, int]] = []
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            async for message in consumer:
                received.append((message.key, message.value, message.partition))
                if len(received) == len(events):
                    break
        return received
    finally:
        await consumer.stop()


def test_published_event_round_trips_with_repo_id_key(
    kafka_settings: KafkaSettings, event: Event
) -> None:
    [(key, value, _)] = asyncio.run(publish_and_receive(kafka_settings, [event]))
    assert key == b"1296269"
    assert Event.model_validate_json(value) == event


def test_events_of_one_repository_share_a_partition(
    kafka_settings: KafkaSettings, event: Event
) -> None:
    later = Event.create(
        event.source,
        event.repo_id,
        event.repo,
        event.occurred_at + timedelta(minutes=1),
        event.payload,
    )
    received = asyncio.run(publish_and_receive(kafka_settings, [event, later, event]))
    assert [key for key, _, _ in received] == [b"1296269"] * 3
    assert len({partition for _, _, partition in received}) == 1


async def lag_after_first_record(settings: KafkaSettings, events: list[Event]) -> dict[int, int]:
    async with kafka_event_publisher(settings, FakeMetrics(), NoOpTracer()) as publisher:
        for event in events:
            await publisher.publish(event)
    metrics = FakeMetrics()
    one_at_a_time = settings.model_copy(update={"max_batch_records": 1})
    async with kafka_batch_source(one_at_a_time, metrics) as source:
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            while not await source.next_batch():
                pass
    return {partition: lag for (_, partition), lag in metrics.lags.items() if lag}


def test_lag_counts_the_records_left_behind_the_fetched_one(
    kafka_settings: KafkaSettings, event: Event
) -> None:
    lags = asyncio.run(lag_after_first_record(kafka_settings, [event, event, event]))
    assert list(lags.values()) == [2]


async def first_record_published_in_a_trace(settings: KafkaSettings, event: Event) -> Record:
    spans = RecordedSpans()
    async with kafka_event_publisher(settings, FakeMetrics(), spans.tracer) as publisher:
        with spans.tracer.start_as_current_span("process raw.github"):
            await publisher.publish(event)
    async with kafka_batch_source(settings, FakeMetrics()) as source:
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            while not (records := await source.next_batch()):
                pass
    return records[0]


def test_the_trace_context_travels_in_record_headers(
    kafka_settings: KafkaSettings, event: Event
) -> None:
    record = asyncio.run(first_record_published_in_a_trace(kafka_settings, event))
    [(name, _)] = record.headers
    assert name == "traceparent"
    assert get_current_span(context_from(record.headers)).get_span_context().is_valid
    assert Event.model_validate_json(record.value) == event


async def broker_topics(settings: KafkaSettings) -> list[str]:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.bootstrap_servers)
    await admin.start()
    try:
        topics: list[str] = await admin.list_topics()
    finally:
        await admin.close()
    return topics


async def open_every_client(settings: KafkaSettings) -> None:
    clients = [
        kafka_batch_source(settings, FakeMetrics()),
        kafka_event_publisher(settings, FakeMetrics(), NoOpTracer()),
        kafka_raw_webhook_source(settings, FakeMetrics()),
        kafka_raw_webhook_publisher(settings, FakeMetrics(), NoOpTracer()),
    ]
    events, raw = MISSING_TOPICS
    for client, topic in zip(clients, (events, events, raw, raw), strict=True):
        with pytest.raises(MissingTopicError, match=f"Kafka topic {topic} does not exist"):
            async with client:
                pass


def test_a_missing_topic_fails_before_any_client_can_create_it(
    kafka_settings: KafkaSettings,
) -> None:
    missing = kafka_settings.model_copy(
        update=dict(zip(("events_topic", "raw_topic"), MISSING_TOPICS, strict=True))
    )
    asyncio.run(open_every_client(missing))
    assert not set(MISSING_TOPICS) & set(asyncio.run(broker_topics(missing)))


def test_an_existing_topic_is_required_without_error(kafka_settings: KafkaSettings) -> None:
    asyncio.run(require_topic(kafka_settings, kafka_settings.events_topic))
