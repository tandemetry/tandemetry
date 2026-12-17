import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

from tandemetry.cli.base import CommandError
from tandemetry.cli.serve import MetricsReaderFactory, ServeCommand
from tandemetry.events.ports import PublishMetrics
from tandemetry.settings import ApiSettings, ClickHouseSettings, GitHubSettings, KafkaSettings
from tests.api.fakes import FakeMetricsReader
from tests.cli.support import NO_ARGUMENTS
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher

GITHUB = GitHubSettings(
    webhook_secret=SecretStr("hook-key"),
    client_id="Iv1.client",
    private_key=SecretStr("pem"),
)


@asynccontextmanager
async def open_fake_raw_publisher(
    settings: KafkaSettings, metrics: PublishMetrics
) -> AsyncIterator[FakeRawPublisher]:
    yield FakeRawPublisher()


METRICS_TOKEN = SecretStr("t" * 32)
COHORTS_PATH = "/api/v1/metrics/cohorts"


@asynccontextmanager
async def open_fake_metrics_reader(
    settings: ClickHouseSettings,
) -> AsyncIterator[FakeMetricsReader]:
    yield FakeMetricsReader()


@asynccontextmanager
async def open_no_metrics_reader(settings: ClickHouseSettings) -> AsyncIterator[FakeMetricsReader]:
    raise AssertionError("the metrics reader must not be opened")
    yield FakeMetricsReader()


def served_app(
    api: ApiSettings, open_reader: MetricsReaderFactory, metrics: FakeMetrics | None = None
) -> tuple[FastAPI, ApiSettings]:
    served: list[tuple[FastAPI, ApiSettings]] = []

    async def serve(app: FastAPI, settings: ApiSettings) -> None:
        served.append((app, settings))

    command = ServeCommand(
        api,
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(),
        metrics or FakeMetrics(),
        FakeAuditLog(),
        open_publisher=open_fake_raw_publisher,
        open_metrics_reader=open_reader,
        serve=serve,
    )
    asyncio.run(command.run(NO_ARGUMENTS))
    [result] = served
    return result


def cohorts_status(app: FastAPI) -> int:
    status: int = TestClient(app).get(COHORTS_PATH).status_code
    return status


def test_serve_requires_the_webhook_secret() -> None:
    command = ServeCommand(
        ApiSettings(),
        GitHubSettings(),
        KafkaSettings(),
        ClickHouseSettings(),
        FakeMetrics(),
        FakeAuditLog(),
    )
    with pytest.raises(CommandError, match="TANDEMETRY_GITHUB__WEBHOOK_SECRET"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_without_a_token_serves_only_webhooks(capsys: pytest.CaptureFixture[str]) -> None:
    api = ApiSettings(port=8123)
    app, settings = served_app(api, open_no_metrics_reader)
    assert settings == api
    assert cohorts_status(app) == 404
    assert "metrics API off" in capsys.readouterr().out


def test_serve_with_a_token_serves_metrics() -> None:
    app, _ = served_app(ApiSettings(metrics_token=METRICS_TOKEN), open_fake_metrics_reader)
    assert cohorts_status(app) == 401


def test_serve_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(
            ServeCommand(
                ApiSettings(), GITHUB, kafka, ClickHouseSettings(), FakeMetrics(), FakeAuditLog()
            ).run(NO_ARGUMENTS)
        )


def test_serve_with_a_token_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    command = ServeCommand(
        ApiSettings(metrics_token=METRICS_TOKEN),
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(port=unused_tcp_port),
        FakeMetrics(),
        FakeAuditLog(),
        open_publisher=open_fake_raw_publisher,
    )
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_served_requests_are_recorded_on_the_command_metrics() -> None:
    metrics = FakeMetrics()
    app, _ = served_app(ApiSettings(), open_no_metrics_reader, metrics)
    TestClient(app).get("/healthz")
    assert metrics.http_requests == [("GET", "/healthz", 200)]
