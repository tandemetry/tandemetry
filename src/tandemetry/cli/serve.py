import argparse
import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol

import uvicorn
from fastapi import FastAPI
from opentelemetry.trace import Tracer

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.api.observability import AuditLog, HttpMetrics
from tandemetry.api.rate_limit import RateLimitMetrics, RateLimits, Tier
from tandemetry.auth.api_keys import ApiKeys, ApiKeyStore
from tandemetry.cli.base import Command, CommandError, reported_failures
from tandemetry.clock import Clock, utc_now
from tandemetry.events.ports import PublishMetrics
from tandemetry.ingest.github.kafka import kafka_raw_webhook_publisher
from tandemetry.ingest.github.ports import DeliveryLedger, RawWebhookPublisher
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.replay import ReplayGuard, ReplayMetrics, Sleep
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.metrics.report import MetricsReader
from tandemetry.observability.tracing import TracerFactory
from tandemetry.ratelimit.gcra import InMemoryRateLimiter, Quota
from tandemetry.settings import (
    ApiSettings,
    ClickHouseSettings,
    GitHubSettings,
    KafkaSettings,
    PostgresSettings,
    RateLimitSettings,
)
from tandemetry.storage.clickhouse_metrics import clickhouse_metrics_reader
from tandemetry.storage.postgres import postgres_engine, require_connection
from tandemetry.storage.postgres_api_keys import PostgresApiKeyStore
from tandemetry.storage.postgres_deliveries import PostgresDeliveryLedger

RawPublisherFactory = Callable[
    [KafkaSettings, PublishMetrics, Tracer], AbstractAsyncContextManager[RawWebhookPublisher]
]
MetricsReaderFactory = Callable[[ClickHouseSettings], AbstractAsyncContextManager[MetricsReader]]
Serve = Callable[[FastAPI, ApiSettings], Awaitable[None]]


class ServeMetrics(HttpMetrics, RateLimitMetrics, PublishMetrics, ReplayMetrics, Protocol): ...


@dataclass(frozen=True)
class ServeStores:
    """The configuration state `serve` reads and writes: API keys and received deliveries."""

    keys: ApiKeyStore
    deliveries: DeliveryLedger


StoresFactory = Callable[[PostgresSettings], AbstractAsyncContextManager[ServeStores]]


@asynccontextmanager
async def postgres_serve_stores(settings: PostgresSettings) -> AsyncIterator[ServeStores]:
    """Both stores on one engine of the configured database, reachable when the block starts."""
    async with postgres_engine(settings) as engine:
        await require_connection(engine)
        yield ServeStores(PostgresApiKeyStore(engine), PostgresDeliveryLedger(engine))


def uvicorn_config(app: FastAPI, settings: ApiSettings) -> uvicorn.Config:
    """Uvicorn on the API address, logging through the app's handlers, without an access log."""
    return uvicorn.Config(
        app,
        host=settings.host,
        port=settings.port,
        log_config=None,
        access_log=False,
        proxy_headers=bool(settings.trusted_proxies),
        forwarded_allow_ips=settings.trusted_proxies or None,
    )


async def serve_with_uvicorn(app: FastAPI, settings: ApiSettings) -> None:
    """Serve the app until the process receives a stop signal."""
    await uvicorn.Server(uvicorn_config(app, settings)).serve()


def in_memory_rate_limits(settings: RateLimitSettings, metrics: RateLimitMetrics) -> RateLimits:
    """Both API rate-limit tiers in this process's memory; a tier at 0 per minute is off."""

    def limiter(tier: Tier, per_minute: int) -> InMemoryRateLimiter | None:
        if per_minute == 0:
            print(f"rate limit per {tier} off")
            return None
        return InMemoryRateLimiter(Quota(per_minute, settings.burst), settings.max_tracked_keys)

    return RateLimits(
        metrics,
        limiter(Tier.CLIENT, settings.client_per_minute),
        limiter(Tier.KEY, settings.key_per_minute),
    )


class ServeCommand(Command):
    help = "receive GitHub webhooks onto the raw Kafka topic and serve metrics until stopped"

    def __init__(
        self,
        api: ApiSettings,
        github: GitHubSettings,
        kafka: KafkaSettings,
        clickhouse: ClickHouseSettings,
        postgres: PostgresSettings,
        metrics: ServeMetrics,
        audit: AuditLog,
        open_tracer: TracerFactory,
        open_publisher: RawPublisherFactory = kafka_raw_webhook_publisher,
        open_metrics_reader: MetricsReaderFactory = clickhouse_metrics_reader,
        open_stores: StoresFactory = postgres_serve_stores,
        clock: Clock = utc_now,
        sleep: Sleep = asyncio.sleep,
        serve: Serve = serve_with_uvicorn,
    ) -> None:
        self._api = api
        self._github = github
        self._kafka = kafka
        self._clickhouse = clickhouse
        self._postgres = postgres
        self._metrics = metrics
        self._audit = audit
        self._open_tracer = open_tracer
        self._open_publisher = open_publisher
        self._open_metrics_reader = open_metrics_reader
        self._open_stores = open_stores
        self._clock = clock
        self._sleep = sleep
        self._serve = serve

    async def run(self, arguments: argparse.Namespace) -> None:
        if not self._github.webhook_secret.get_secret_value():
            raise CommandError("set TANDEMETRY_GITHUB__WEBHOOK_SECRET")
        signature = WebhookSignature(self._github.webhook_secret)
        with reported_failures(
            kafka=self._kafka, clickhouse=self._clickhouse, postgres=self._postgres
        ):
            async with (
                self._open_tracer() as tracer,
                self._open_publisher(self._kafka, self._metrics, tracer) as publisher,
                self._open_metrics_reader(self._clickhouse) as reader,
                self._open_stores(self._postgres) as stores,
            ):
                access = MetricsAccess(
                    reader, ApiKeys(stores.keys, self._clock), self._api.metrics_default_weeks
                )
                window = timedelta(hours=self._github.replay_window_h)
                replays = ReplayGuard(
                    stores.deliveries,
                    self._metrics,
                    self._clock,
                    window,
                    self._github.replay_timeout_s,
                )
                receiver = WebhookReceiver(signature, publisher, replays)
                limits = in_memory_rate_limits(self._api.rate_limit, self._metrics)
                app = create_app(
                    receiver,
                    self._api.max_body_bytes,
                    self._metrics,
                    self._audit,
                    limits,
                    tracer,
                    access,
                )
                purging = asyncio.create_task(
                    replays.purge_forever(self._github.delivery_purge_interval_s, self._sleep)
                )
                try:
                    await self._serve(app, self._api)
                finally:
                    purging.cancel()
                    with suppress(asyncio.CancelledError):
                        await purging
