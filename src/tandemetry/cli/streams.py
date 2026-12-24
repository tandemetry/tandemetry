import argparse
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Protocol

from opentelemetry.trace import NoOpTracer

from tandemetry.attribution.catalog import configured_catalogs
from tandemetry.attribution.engine import AttributionEngine
from tandemetry.attribution.pipeline import PullRequestAttributor
from tandemetry.cli.base import (
    Command,
    DeadLetterFactory,
    PublisherFactory,
    SourceFactory,
    reported_failures,
)
from tandemetry.clock import utc_now
from tandemetry.events.consumer import EventConsumer
from tandemetry.events.kafka import (
    kafka_attribution_dead_letters,
    kafka_attribution_source,
    kafka_batch_source,
    kafka_event_dead_letters,
    kafka_event_publisher,
)
from tandemetry.events.ports import ConsumerMetrics, EventSink, PublishMetrics
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.metrics.rework import configured_rework_ignores
from tandemetry.observability.tracing import TracerFactory
from tandemetry.settings import (
    AttributionSettings,
    ClickHouseSettings,
    KafkaSettings,
    PostgresSettings,
    RetentionSettings,
    ReworkSettings,
)
from tandemetry.storage.clickhouse import (
    ClickHouseEventStore,
    ClickHouseMigrator,
    clickhouse_client,
    clickhouse_event_store,
)
from tandemetry.storage.clickhouse_attribution import (
    ClickHouseAttributionStore,
    ClickHousePullRequestHistories,
)
from tandemetry.storage.clickhouse_retention import ClickHouseEventRetention
from tandemetry.storage.clickhouse_rework import ClickHouseReworkIgnoreStore
from tandemetry.storage.postgres import PostgresMigrator, postgres_engine

PostgresMigration = Callable[[PostgresSettings], Awaitable[str | None]]
SinkFactory = Callable[[ClickHouseSettings], AbstractAsyncContextManager[EventSink]]
AttributorFactory = Callable[
    [ClickHouseSettings, AttributionEngine], AbstractAsyncContextManager[EventSink]
]


class StreamMetrics(ConsumerMetrics, PublishMetrics, Protocol): ...


async def migrate_postgres(settings: PostgresSettings) -> str | None:
    """Apply pending PostgreSQL migrations; the revision the database is at afterwards."""
    async with postgres_engine(settings) as engine:
        return await PostgresMigrator(engine, settings).apply()


class MigrateCommand(Command):
    help = "apply ClickHouse and PostgreSQL migrations and sync view and retention settings"

    def __init__(
        self,
        settings: ClickHouseSettings,
        rework: ReworkSettings,
        retention: RetentionSettings,
        postgres: PostgresSettings,
        migrate_postgres: PostgresMigration = migrate_postgres,
    ) -> None:
        self._settings = settings
        self._rework = rework
        self._retention = retention
        self._postgres = postgres
        self._migrate_postgres = migrate_postgres

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(clickhouse=self._settings):
            ignores = configured_rework_ignores(
                self._rework.custom_ignored_paths,
                replace_built_in=self._rework.replace_built_in_ignores,
            )
            async with clickhouse_client(self._settings) as client:
                applied = await ClickHouseMigrator(client).apply()
                await ClickHouseReworkIgnoreStore(client).write(ignores)
                await ClickHouseEventRetention(client).apply(self._retention)
        days = self._retention.events_days
        print(f"events kept {f'{days} days' if days else 'forever'}")
        with reported_failures(postgres=self._postgres):
            revision = await self._migrate_postgres(self._postgres)
        print(
            f"applied: {', '.join(applied) or 'nothing'}; "
            f"rework ignores {len(ignores.paths)} paths; "
            f"PostgreSQL at revision {revision}"
        )


class PublishSampleCommand(Command):
    help = "publish a fixed sample event to Kafka"

    def __init__(
        self,
        settings: KafkaSettings,
        metrics: PublishMetrics,
        open_publisher: PublisherFactory = kafka_event_publisher,
    ) -> None:
        self._settings = settings
        self._metrics = metrics
        self._open_publisher = open_publisher

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(kafka=self._settings):
            async with self._open_publisher(
                self._settings, self._metrics, NoOpTracer()
            ) as publisher:
                await publisher.publish(SAMPLE_EVENT)
        print(f"published {SAMPLE_EVENT.event_id} to {self._settings.events_topic}")


class ConsumeCommand(Command):
    help = "consume events from Kafka into ClickHouse until interrupted"

    def __init__(
        self,
        kafka: KafkaSettings,
        clickhouse: ClickHouseSettings,
        metrics: StreamMetrics,
        open_tracer: TracerFactory,
        open_source: SourceFactory = kafka_batch_source,
        open_sink: SinkFactory = clickhouse_event_store,
        open_dead_letters: DeadLetterFactory = kafka_event_dead_letters,
    ) -> None:
        self._kafka = kafka
        self._clickhouse = clickhouse
        self._metrics = metrics
        self._open_tracer = open_tracer
        self._open_source = open_source
        self._open_sink = open_sink
        self._open_dead_letters = open_dead_letters

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(kafka=self._kafka, clickhouse=self._clickhouse):
            async with (
                self._open_tracer() as tracer,
                self._open_sink(self._clickhouse) as sink,
                self._open_dead_letters(self._kafka, self._metrics, tracer) as dead_letters,
                self._open_source(self._kafka, self._metrics) as source,
            ):
                print(f"consuming {self._kafka.events_topic} as {self._kafka.consumer_group}")
                await EventConsumer(source, sink, dead_letters, self._metrics, tracer).run()


@asynccontextmanager
async def clickhouse_attributor(
    settings: ClickHouseSettings, engine: AttributionEngine
) -> AsyncIterator[PullRequestAttributor]:
    """A pull request attributor on the configured ClickHouse database, open for the block."""
    async with clickhouse_client(settings) as client:
        yield PullRequestAttributor(
            ClickHouseEventStore(client),
            ClickHousePullRequestHistories(client),
            engine,
            ClickHouseAttributionStore(client),
            utc_now,
        )


class AttributeCommand(Command):
    help = "attribute pull requests from Kafka events into ClickHouse until interrupted"

    def __init__(
        self,
        kafka: KafkaSettings,
        clickhouse: ClickHouseSettings,
        attribution: AttributionSettings,
        metrics: StreamMetrics,
        open_tracer: TracerFactory,
        open_source: SourceFactory = kafka_attribution_source,
        open_attributor: AttributorFactory = clickhouse_attributor,
        open_dead_letters: DeadLetterFactory = kafka_attribution_dead_letters,
    ) -> None:
        self._kafka = kafka
        self._clickhouse = clickhouse
        self._attribution = attribution
        self._metrics = metrics
        self._open_tracer = open_tracer
        self._open_source = open_source
        self._open_attributor = open_attributor
        self._open_dead_letters = open_dead_letters

    async def run(self, arguments: argparse.Namespace) -> None:
        with reported_failures(kafka=self._kafka, clickhouse=self._clickhouse):
            engine = AttributionEngine(configured_catalogs(self._attribution.custom_catalog))
            async with (
                self._open_tracer() as tracer,
                self._open_attributor(self._clickhouse, engine) as attributor,
                self._open_dead_letters(self._kafka, self._metrics, tracer) as dead_letters,
                self._open_source(self._kafka, self._metrics) as source,
            ):
                print(f"attributing {self._kafka.events_topic} as {self._kafka.attribution_group}")
                await EventConsumer(source, attributor, dead_letters, self._metrics, tracer).run()
