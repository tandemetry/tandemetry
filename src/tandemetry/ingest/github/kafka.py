from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from opentelemetry.trace import Tracer

from tandemetry.events.kafka import (
    KafkaBatchSource,
    KafkaDeadLetterQueue,
    KafkaRepositoryPublisher,
    kafka_dead_letter_queue,
    kafka_producer,
    kafka_topic_source,
)
from tandemetry.events.ports import LagMetrics, PublishMetrics
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.settings import KafkaSettings


@asynccontextmanager
async def kafka_raw_webhook_publisher(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaRepositoryPublisher[RawWebhook]]:
    """A raw webhook publisher to the configured raw topic, open for the block."""
    async with kafka_producer(settings, settings.raw_topic) as producer:
        yield KafkaRepositoryPublisher(producer, settings.raw_topic, metrics, tracer)


@asynccontextmanager
async def kafka_raw_webhook_source(
    settings: KafkaSettings, metrics: LagMetrics
) -> AsyncIterator[KafkaBatchSource]:
    """A batch source on the raw topic for the normalizer consumer group, open for the block."""
    async with kafka_topic_source(
        settings,
        settings.raw_topic,
        settings.normalizer_group,
        settings.normalizer_max_poll_interval_ms,
        metrics,
    ) as source:
        yield source


@asynccontextmanager
async def kafka_raw_dead_letters(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[KafkaDeadLetterQueue]:
    """The dead-letter queue of the normalizer consumer group, open for the block."""
    async with kafka_dead_letter_queue(
        settings, settings.raw_dead_letter_topic, settings.normalizer_group, metrics, tracer
    ) as queue:
        yield queue
