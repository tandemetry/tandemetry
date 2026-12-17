import argparse
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Protocol

import uvicorn
from fastapi import FastAPI

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.api.observability import AuditLog, HttpMetrics
from tandemetry.cli.base import Command, CommandError, reported_failures
from tandemetry.events.ports import PublishMetrics
from tandemetry.ingest.github.kafka import kafka_raw_webhook_publisher
from tandemetry.ingest.github.ports import RawWebhookPublisher
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.metrics.report import MetricsReader
from tandemetry.settings import ApiSettings, ClickHouseSettings, GitHubSettings, KafkaSettings
from tandemetry.storage.clickhouse_metrics import clickhouse_metrics_reader

RawPublisherFactory = Callable[
    [KafkaSettings, PublishMetrics], AbstractAsyncContextManager[RawWebhookPublisher]
]
MetricsReaderFactory = Callable[[ClickHouseSettings], AbstractAsyncContextManager[MetricsReader]]
Serve = Callable[[FastAPI, ApiSettings], Awaitable[None]]


class ServeMetrics(HttpMetrics, PublishMetrics, Protocol): ...


async def serve_with_uvicorn(app: FastAPI, settings: ApiSettings) -> None:
    """Serve the app until the process receives a stop signal."""
    config = uvicorn.Config(
        app, host=settings.host, port=settings.port, log_config=None, access_log=False
    )
    await uvicorn.Server(config).serve()


class ServeCommand(Command):
    help = "receive GitHub webhooks onto the raw Kafka topic and serve metrics until stopped"

    def __init__(
        self,
        api: ApiSettings,
        github: GitHubSettings,
        kafka: KafkaSettings,
        clickhouse: ClickHouseSettings,
        metrics: ServeMetrics,
        audit: AuditLog,
        open_publisher: RawPublisherFactory = kafka_raw_webhook_publisher,
        open_metrics_reader: MetricsReaderFactory = clickhouse_metrics_reader,
        serve: Serve = serve_with_uvicorn,
    ) -> None:
        self._api = api
        self._github = github
        self._kafka = kafka
        self._clickhouse = clickhouse
        self._metrics = metrics
        self._audit = audit
        self._open_publisher = open_publisher
        self._open_metrics_reader = open_metrics_reader
        self._serve = serve

    async def run(self, arguments: argparse.Namespace) -> None:
        if not self._github.webhook_secret.get_secret_value():
            raise CommandError("set TANDEMETRY_GITHUB__WEBHOOK_SECRET")
        signature = WebhookSignature(self._github.webhook_secret)
        with reported_failures(kafka=self._kafka, clickhouse=self._clickhouse):
            async with (
                self._open_publisher(self._kafka, self._metrics) as publisher,
                self._metrics_access() as access,
            ):
                receiver = WebhookReceiver(signature, publisher)
                app = create_app(
                    receiver, self._api.max_body_bytes, self._metrics, self._audit, access
                )
                await self._serve(app, self._api)

    @asynccontextmanager
    async def _metrics_access(self) -> AsyncIterator[MetricsAccess | None]:
        if not self._api.metrics_token.get_secret_value():
            print("metrics API off: set TANDEMETRY_API__METRICS_TOKEN")
            yield None
            return
        async with self._open_metrics_reader(self._clickhouse) as reader:
            yield MetricsAccess(reader, self._api.metrics_token, self._api.metrics_default_weeks)
