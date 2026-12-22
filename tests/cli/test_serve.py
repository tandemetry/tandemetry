import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.trace import Tracer
from pydantic import SecretStr

from tandemetry.cli.base import CommandError
from tandemetry.cli.serve import (
    MetricsReaderFactory,
    ServeCommand,
    ServeStores,
    StoresFactory,
    uvicorn_config,
)
from tandemetry.events.ports import PublishMetrics
from tandemetry.settings import (
    ApiSettings,
    ClickHouseSettings,
    GitHubSettings,
    KafkaSettings,
    PostgresSettings,
    RateLimitSettings,
    RedisSettings,
)
from tests.api.fakes import AUTHORIZED, NOW, FakeMetricsReader, active_key, key_store
from tests.cli.support import NO_ARGUMENTS
from tests.fakes import (
    FakeAuditLog,
    FakeDeliveryLedger,
    FakeMetrics,
    FakeRawPublisher,
    open_no_op_tracer,
)

GITHUB = GitHubSettings(
    webhook_secret=SecretStr("hook-key"),
    client_id="Iv1.client",
    private_key=SecretStr("pem"),
)


@asynccontextmanager
async def open_fake_raw_publisher(
    settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
) -> AsyncIterator[FakeRawPublisher]:
    yield FakeRawPublisher()


COHORTS_PATH = "/api/v1/metrics/cohorts"


@asynccontextmanager
async def open_fake_metrics_reader(
    settings: ClickHouseSettings,
) -> AsyncIterator[FakeMetricsReader]:
    yield FakeMetricsReader()


class WaitingSleeps:
    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
        await asyncio.Event().wait()


def fake_stores(ledger: FakeDeliveryLedger) -> StoresFactory:
    @asynccontextmanager
    async def open_stores(settings: PostgresSettings) -> AsyncIterator[ServeStores]:
        yield ServeStores(key_store(active_key()), ledger)

    return open_stores


def served_app(
    api: ApiSettings,
    open_reader: MetricsReaderFactory = open_fake_metrics_reader,
    metrics: FakeMetrics | None = None,
    ledger: FakeDeliveryLedger | None = None,
    sleep: WaitingSleeps | None = None,
) -> tuple[FastAPI, ApiSettings]:
    served: list[tuple[FastAPI, ApiSettings]] = []

    async def serve(app: FastAPI, settings: ApiSettings) -> None:
        served.append((app, settings))
        await asyncio.sleep(0)

    command = ServeCommand(
        api,
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(),
        PostgresSettings(),
        RedisSettings(),
        metrics or FakeMetrics(),
        FakeAuditLog(),
        open_no_op_tracer,
        open_publisher=open_fake_raw_publisher,
        open_metrics_reader=open_reader,
        open_stores=fake_stores(ledger or FakeDeliveryLedger()),
        clock=lambda: NOW,
        sleep=sleep or WaitingSleeps(),
        serve=serve,
    )
    asyncio.run(command.run(NO_ARGUMENTS))
    [result] = served
    return result


def cohorts_status(app: FastAPI, headers: dict[str, str] | None = None) -> int:
    status: int = TestClient(app).get(COHORTS_PATH, headers=headers).status_code
    return status


def test_serve_requires_the_webhook_secret() -> None:
    command = ServeCommand(
        ApiSettings(),
        GitHubSettings(),
        KafkaSettings(),
        ClickHouseSettings(),
        PostgresSettings(),
        RedisSettings(),
        FakeMetrics(),
        FakeAuditLog(),
        open_no_op_tracer,
    )
    with pytest.raises(CommandError, match="TANDEMETRY_GITHUB__WEBHOOK_SECRET"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_guards_the_metrics_with_keys_from_the_opened_store() -> None:
    api = ApiSettings(port=8123)
    app, settings = served_app(api)
    assert settings == api
    assert (cohorts_status(app), cohorts_status(app, AUTHORIZED)) == (401, 200)


def test_serve_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(
            ServeCommand(
                ApiSettings(),
                GITHUB,
                kafka,
                ClickHouseSettings(),
                PostgresSettings(),
                RedisSettings(),
                FakeMetrics(),
                FakeAuditLog(),
                open_no_op_tracer,
            ).run(NO_ARGUMENTS)
        )


def test_serve_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    command = ServeCommand(
        ApiSettings(),
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(port=unused_tcp_port),
        PostgresSettings(),
        RedisSettings(),
        FakeMetrics(),
        FakeAuditLog(),
        open_no_op_tracer,
        open_publisher=open_fake_raw_publisher,
    )
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_reports_unreachable_postgres(unused_tcp_port: int) -> None:
    command = ServeCommand(
        ApiSettings(),
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(),
        PostgresSettings(port=unused_tcp_port),
        RedisSettings(),
        FakeMetrics(),
        FakeAuditLog(),
        open_no_op_tracer,
        open_publisher=open_fake_raw_publisher,
        open_metrics_reader=open_fake_metrics_reader,
    )
    with pytest.raises(CommandError, match=f"PostgreSQL at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_purges_old_deliveries_until_it_stops() -> None:
    ledger, sleep = FakeDeliveryLedger(), WaitingSleeps()
    served_app(ApiSettings(), ledger=ledger, sleep=sleep)
    assert ledger.purged_before == [NOW - timedelta(hours=24)]
    assert sleep.waits == [3600.0]


def test_served_requests_are_recorded_on_the_command_metrics() -> None:
    metrics = FakeMetrics()
    app, _ = served_app(ApiSettings(), metrics=metrics)
    TestClient(app).get("/healthz")
    assert metrics.http_requests == [("GET", "/healthz", 200)]


def test_uvicorn_trusts_no_forwarded_headers_unless_proxies_are_configured() -> None:
    app = FastAPI()
    direct = uvicorn_config(app, ApiSettings())
    proxied = uvicorn_config(app, ApiSettings(trusted_proxies="10.0.0.0/8"))
    assert (direct.proxy_headers, proxied.proxy_headers) == (False, True)
    assert proxied.forwarded_allow_ips == "10.0.0.0/8"
    assert (direct.access_log, direct.log_config) == (False, None)


def test_a_tier_at_zero_per_minute_is_off(capsys: pytest.CaptureFixture[str]) -> None:
    api = ApiSettings(rate_limit=RateLimitSettings(client_per_minute=0, burst=1))
    app, _ = served_app(api)
    client = TestClient(app)
    assert {cohorts_status(app) for _ in range(5)} == {401}
    statuses = [client.get(COHORTS_PATH, headers=AUTHORIZED).status_code for _ in range(2)]
    assert statuses == [200, 429]
    assert "rate limit per client off" in capsys.readouterr().out
