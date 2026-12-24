from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import IllegalStateError
from aiokafka.structs import TopicPartition
from opentelemetry.context import Context
from opentelemetry.trace import SpanKind, Tracer

from tandemetry.clock import Clock, utc_now
from tandemetry.events.dead_letters import (
    DeadLetter,
    RecordHeaders,
    dead_letter_headers,
    original_headers,
)
from tandemetry.events.envelope import Event
from tandemetry.events.ports import LagMetrics, PublishMetrics, Record
from tandemetry.observability.tracing import (
    context_from,
    messaging_attributes,
    redacted_span,
    trace_headers,
)
from tandemetry.settings import KafkaSettings
from tandemetry.tls import verifying_context

DEAD_LETTER_HEADROOM_BYTES = 65_536


class MissingTopicError(Exception):
    """A configured Kafka topic that does not exist on the broker."""


class MessageSender(Protocol):
    async def send_and_wait(
        self, topic: str, value: bytes, key: bytes | None, headers: RecordHeaders
    ) -> object: ...


class RepositoryMessage(Protocol):
    @property
    def repo_id(self) -> int: ...

    def model_dump_json(self) -> str: ...


@contextmanager
def reported_send(
    topic: str, metrics: PublishMetrics, tracer: Tracer, context: Context | None = None
) -> Iterator[None]:
    """A producer span and the outcome count of the one message sent in the block."""
    try:
        with redacted_span(
            tracer,
            f"send {topic}",
            kind=SpanKind.PRODUCER,
            context=context,
            attributes=messaging_attributes(topic, "send"),
        ):
            yield
    except Exception:
        metrics.publish_failed(topic)
        raise
    metrics.published(topic)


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
        with reported_send(self._topic, self._metrics, self._tracer):
            await self._sender.send_and_wait(
                self._topic, value=value, key=key, headers=trace_headers()
            )


class KafkaDeadLetterQueue:
    """Dead letters of one consumer group, kept as they were with the failure in added headers."""

    def __init__(
        self,
        sender: MessageSender,
        topic: str,
        group: str,
        metrics: PublishMetrics,
        tracer: Tracer,
        clock: Clock = utc_now,
    ) -> None:
        self._sender = sender
        self._topic = topic
        self._group = group
        self._metrics = metrics
        self._tracer = tracer
        self._clock = clock

    async def put(self, letter: DeadLetter) -> None:
        record = letter.record
        with reported_send(self._topic, self._metrics, self._tracer, context_from(record.headers)):
            await self._sender.send_and_wait(
                self._topic,
                value=record.value,
                key=record.key,
                headers=dead_letter_headers(letter, self._group, self._clock()),
            )


class KafkaRecordPublisher:
    """Publishes dead letters to a topic as the records they were before they failed."""

    def __init__(
        self, sender: MessageSender, topic: str, metrics: PublishMetrics, tracer: Tracer
    ) -> None:
        self._sender = sender
        self._topic = topic
        self._metrics = metrics
        self._tracer = tracer

    async def publish(self, record: Record) -> None:
        with reported_send(self._topic, self._metrics, self._tracer, context_from(record.headers)):
            await self._sender.send_and_wait(
                self._topic,
                value=record.value,
                key=record.key,
                headers=original_headers(record.headers),
            )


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
async def kafka_producer(
    settings: KafkaSettings, topic: str, headroom_bytes: int = 0
) -> AsyncIterator[AIOKafkaProducer]:
    """An idempotent producer to an existing topic, acknowledged by all in-sync replicas."""
    await require_topic(settings, topic)
    producer = AIOKafkaProducer(
        **connection_options(settings),
        acks="all",
        enable_idempotence=True,
        max_request_size=settings.max_message_bytes + headroom_bytes,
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


@asynccontextmanager
async def kafka_dead_letter_queue(
    settings: KafkaSettings, topic: str, group: str, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaDeadLetterQueue]:
    """A dead-letter queue on an existing topic, open for the block."""
    async with kafka_producer(settings, topic, DEAD_LETTER_HEADROOM_BYTES) as producer:
        yield KafkaDeadLetterQueue(producer, topic, group, metrics, tracer)


@asynccontextmanager
async def kafka_event_dead_letters(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaDeadLetterQueue]:
    """The dead-letter queue of the ClickHouse consumer group, open for the block."""
    async with kafka_dead_letter_queue(
        settings, settings.events_dead_letter_topic, settings.consumer_group, metrics, tracer
    ) as queue:
        yield queue


@asynccontextmanager
async def kafka_attribution_dead_letters(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaDeadLetterQueue]:
    """The dead-letter queue of the attribution consumer group, open for the block."""
    async with kafka_dead_letter_queue(
        settings, settings.events_dead_letter_topic, settings.attribution_group, metrics, tracer
    ) as queue:
        yield queue


@asynccontextmanager
async def kafka_record_publisher(
    settings: KafkaSettings, topic: str, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaRecordPublisher]:
    """A publisher of replayed records to an existing topic, open for the block."""
    async with kafka_producer(settings, topic) as producer:
        yield KafkaRecordPublisher(producer, topic, metrics, tracer)


class ConsumedMessage(Protocol):
    @property
    def topic(self) -> str: ...
    @property
    def partition(self) -> int: ...
    @property
    def offset(self) -> int: ...
    @property
    def key(self) -> bytes | None: ...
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


def consumed_record(message: ConsumedMessage) -> Record:
    """The domain record of a consumed message; a tombstone has an empty value."""
    return Record(
        message.topic,
        message.partition,
        message.offset,
        message.value or b"",
        tuple(message.headers),
        message.key,
    )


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
        return [consumed_record(message) for messages in batches.values() for message in messages]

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


class BoundedFetcher(Protocol):
    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> Mapping[TopicPartition, Sequence[ConsumedMessage]]: ...

    async def position(self, partition: TopicPartition) -> int: ...

    async def commit(self, offsets: Mapping[TopicPartition, int]) -> None: ...


class KafkaDeadLetterSource:
    """Dead letters up to the given end offsets; later ones wait for the next run."""

    def __init__(
        self,
        fetcher: BoundedFetcher,
        ends: Mapping[TopicPartition, int],
        timeout_ms: int,
        max_records: int,
    ) -> None:
        self._fetcher = fetcher
        self._ends = ends
        self._timeout_ms = timeout_ms
        self._max_records = max_records
        self._returned: dict[TopicPartition, int] = {}

    async def next_batch(self) -> Sequence[Record]:
        while await self._remaining():
            batches = await self._fetcher.getmany(
                timeout_ms=self._timeout_ms, max_records=self._max_records
            )
            records = [
                consumed_record(message)
                for partition, messages in batches.items()
                for message in messages
                if message.offset < self._ends[partition]
            ]
            if records:
                for record in records:
                    partition = TopicPartition(record.topic, record.partition)
                    self._returned[partition] = record.offset + 1
                return records
        return []

    async def commit(self) -> None:
        await self._fetcher.commit(self._returned)

    async def _remaining(self) -> bool:
        for partition, end in self._ends.items():
            if await self._fetcher.position(partition) < end:
                return True
        return False


async def topic_partitions(settings: KafkaSettings, topic: str) -> list[TopicPartition]:
    """Every partition of an existing topic."""
    await require_topic(settings, topic)
    admin = AIOKafkaAdminClient(**connection_options(settings))
    try:
        await admin.start()
        [description] = await admin.describe_topics([topic])
    finally:
        await admin.close()
    return [
        TopicPartition(topic, partition["partition"]) for partition in description["partitions"]
    ]


@asynccontextmanager
async def kafka_dead_letter_source(
    settings: KafkaSettings, topic: str
) -> AsyncIterator[KafkaDeadLetterSource]:
    """The dead letters of an existing topic not yet replayed, open for the block."""
    partitions = await topic_partitions(settings, topic)
    consumer = AIOKafkaConsumer(
        **connection_options(settings),
        group_id=settings.replay_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_partition_fetch_bytes=settings.max_message_bytes + DEAD_LETTER_HEADROOM_BYTES,
    )
    try:
        await consumer.start()
        consumer.assign(partitions)
        yield KafkaDeadLetterSource(
            consumer,
            await consumer.end_offsets(partitions),
            settings.poll_timeout_ms,
            settings.max_batch_records,
        )
    finally:
        await consumer.stop()
