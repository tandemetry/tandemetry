from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import IllegalStateError
from aiokafka.structs import TopicPartition
from opentelemetry.trace import SpanKind, Tracer

from tandemetry.events.envelope import Event
from tandemetry.events.ports import LagMetrics, PublishMetrics, Record
from tandemetry.observability.tracing import messaging_attributes, redacted_span, trace_headers
from tandemetry.settings import KafkaSettings
from tandemetry.tls import verifying_context


class MissingTopicError(Exception):
    """A configured Kafka topic that does not exist on the broker."""


class MessageSender(Protocol):
    async def send_and_wait(
        self, topic: str, value: bytes, key: bytes, headers: list[tuple[str, bytes]]
    ) -> object: ...


class RepositoryMessage(Protocol):
    @property
    def repo_id(self) -> int: ...

    def model_dump_json(self) -> str: ...


class KafkaRepositoryPublisher[Message: RepositoryMessage]:
    """Publisher keyed by `repo_id`, so each repository's messages stay in order."""

    def __init__(
        self, sender: MessageSender, topic: str, metrics: PublishMetrics, tracer: Tracer
    ) -> None:
        self._sender = sender
        self._topic = topic
        self._metrics = metrics
        self._tracer = tracer

    async def publish(self, message: Message) -> None:
        value, key = message.model_dump_json().encode(), str(message.repo_id).encode()
        try:
            with redacted_span(
                self._tracer,
                f"send {self._topic}",
                kind=SpanKind.PRODUCER,
                attributes=messaging_attributes(self._topic, "send"),
            ):
                await self._sender.send_and_wait(
                    self._topic, value=value, key=key, headers=trace_headers()
                )
        except Exception:
            self._metrics.publish_failed(self._topic)
            raise
        self._metrics.published(self._topic)


def connection_options(settings: KafkaSettings) -> dict[str, Any]:
    """The broker address and transport security every Kafka client of the service connects with."""
    options: dict[str, Any] = {
        "bootstrap_servers": settings.bootstrap_servers,
        "security_protocol": settings.security_protocol,
    }
    if settings.security_protocol == "SASL_SSL":
        options |= {
            "ssl_context": verifying_context(settings.ca_file),
            "sasl_mechanism": settings.sasl_mechanism,
            "sasl_plain_username": settings.sasl_username,
            "sasl_plain_password": settings.sasl_password.get_secret_value(),
        }
    return options


async def require_topic(settings: KafkaSettings, topic: str) -> None:
    """Raise MissingTopicError unless `topic` exists on the broker."""
    admin = AIOKafkaAdminClient(**connection_options(settings))
    try:
        await admin.start()
        topics = await admin.list_topics()
    finally:
        await admin.close()
    if topic not in topics:
        raise MissingTopicError(
            f"Kafka topic {topic} does not exist at {settings.bootstrap_servers}: create it first"
        )


@asynccontextmanager
async def kafka_producer(settings: KafkaSettings, topic: str) -> AsyncIterator[AIOKafkaProducer]:
    """An idempotent producer to an existing topic, acknowledged by all in-sync replicas."""
    await require_topic(settings, topic)
    producer = AIOKafkaProducer(
        **connection_options(settings),
        acks="all",
        enable_idempotence=True,
        max_request_size=settings.max_message_bytes,
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()


@asynccontextmanager
async def kafka_event_publisher(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaRepositoryPublisher[Event]]:
    """An event publisher to the configured Kafka topic, open for the duration of the block."""
    async with kafka_producer(settings, settings.events_topic) as producer:
        yield KafkaRepositoryPublisher(producer, settings.events_topic, metrics, tracer)


class ConsumedMessage(Protocol):
    @property
    def topic(self) -> str: ...
    @property
    def partition(self) -> int: ...
    @property
    def offset(self) -> int: ...
    @property
    def value(self) -> bytes | None: ...
    @property
    def headers(self) -> Sequence[tuple[str, bytes | None]]: ...


class MessageFetcher(Protocol):
    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> Mapping[object, Sequence[ConsumedMessage]]: ...

    async def commit(self) -> None: ...

    def assignment(self) -> set[TopicPartition]: ...

    def highwater(self, partition: TopicPartition) -> int | None: ...

    async def position(self, partition: TopicPartition) -> int: ...


class KafkaBatchSource:
    """Batch source over a Kafka consumer group with manual offset commits."""

    def __init__(
        self, fetcher: MessageFetcher, timeout_ms: int, max_records: int, metrics: LagMetrics
    ) -> None:
        self._fetcher = fetcher
        self._timeout_ms = timeout_ms
        self._max_records = max_records
        self._metrics = metrics
        self._measured: set[TopicPartition] = set()

    async def next_batch(self) -> Sequence[Record]:
        batches = await self._fetcher.getmany(
            timeout_ms=self._timeout_ms, max_records=self._max_records
        )
        await self._measure_lag()
        return [
            Record(
                message.topic,
                message.partition,
                message.offset,
                message.value or b"",
                tuple(message.headers),
            )
            for messages in batches.values()
            for message in messages
        ]

    async def _measure_lag(self) -> None:
        highwaters = {
            partition: highwater
            for partition in self._fetcher.assignment()
            if (highwater := self._fetcher.highwater(partition)) is not None
        }
        measured: set[TopicPartition] = set()
        for partition, highwater in highwaters.items():
            try:
                position = await self._fetcher.position(partition)
            except IllegalStateError:
                continue
            self._metrics.partition_lag(partition.topic, partition.partition, highwater - position)
            measured.add(partition)
        for gone in self._measured - measured:
            self._metrics.partition_unassigned(gone.topic, gone.partition)
        self._measured = measured

    async def commit(self) -> None:
        await self._fetcher.commit()


@asynccontextmanager
async def kafka_batch_source(
    settings: KafkaSettings, metrics: LagMetrics
) -> AsyncIterator[KafkaBatchSource]:
    """A batch source on the configured events topic and consumer group, open for the block."""
    async with kafka_topic_source(
        settings,
        settings.events_topic,
        settings.consumer_group,
        settings.max_poll_interval_ms,
        metrics,
    ) as source:
        yield source


@asynccontextmanager
async def kafka_attribution_source(
    settings: KafkaSettings, metrics: LagMetrics
) -> AsyncIterator[KafkaBatchSource]:
    """A batch source on the configured events topic and attribution group, open for the block."""
    async with kafka_topic_source(
        settings,
        settings.events_topic,
        settings.attribution_group,
        settings.max_poll_interval_ms,
        metrics,
    ) as source:
        yield source


@asynccontextmanager
async def kafka_topic_source(
    settings: KafkaSettings,
    topic: str,
    group_id: str,
    max_poll_interval_ms: int,
    metrics: LagMetrics,
) -> AsyncIterator[KafkaBatchSource]:
    """A batch source on an existing topic and consumer group with manual commits."""
    await require_topic(settings, topic)
    consumer = AIOKafkaConsumer(
        topic,
        **connection_options(settings),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_interval_ms=max_poll_interval_ms,
        max_partition_fetch_bytes=settings.max_message_bytes,
    )
    try:
        await consumer.start()
        yield KafkaBatchSource(
            consumer, settings.poll_timeout_ms, settings.max_batch_records, metrics
        )
    finally:
        await consumer.stop()
