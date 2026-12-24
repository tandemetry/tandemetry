import argparse
from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager

from opentelemetry.trace import NoOpTracer, Tracer

from tandemetry.cli.base import Command, reported_failures
from tandemetry.events.dead_letters import DeadLetterReplay, DeadLetterSource, RecordPublisher
from tandemetry.events.kafka import kafka_dead_letter_source, kafka_record_publisher
from tandemetry.events.ports import PublishMetrics
from tandemetry.settings import KafkaSettings

DeadLetterSourceFactory = Callable[
    [KafkaSettings, str], AbstractAsyncContextManager[DeadLetterSource]
]
RecordPublisherFactory = Callable[
    [KafkaSettings, str, PublishMetrics, Tracer], AbstractAsyncContextManager[RecordPublisher]
]


class ReplayDeadLettersCommand(Command):
    help = "copy dead letters not yet replayed back to the topic they came from"

    def __init__(
        self,
        settings: KafkaSettings,
        metrics: PublishMetrics,
        open_source: DeadLetterSourceFactory = kafka_dead_letter_source,
        open_publisher: RecordPublisherFactory = kafka_record_publisher,
    ) -> None:
        self._settings = settings
        self._metrics = metrics
        self._open_source = open_source
        self._open_publisher = open_publisher
        self._streams: Mapping[str, tuple[str, str]] = {
            "raw": (settings.raw_dead_letter_topic, settings.raw_topic),
            "events": (settings.events_dead_letter_topic, settings.events_topic),
        }

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("stream", choices=tuple(self._streams), help="which dead letters")

    async def run(self, arguments: argparse.Namespace) -> None:
        dead_letters, target = self._streams[arguments.stream]
        with reported_failures(kafka=self._settings):
            async with (
                self._open_publisher(
                    self._settings, target, self._metrics, NoOpTracer()
                ) as publisher,
                self._open_source(self._settings, dead_letters) as source,
            ):
                replayed = await DeadLetterReplay(source, publisher).run()
        print(f"replayed {replayed} records from {dead_letters} to {target}")
