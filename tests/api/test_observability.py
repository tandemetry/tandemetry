import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr
from starlette.types import Message, Receive, Scope, Send

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.api.observability import HttpMetricsMiddleware
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tests.api.fakes import FakeMetricsReader
from tests.fakes import FakeMetrics, FakeRawPublisher, TickingStopwatch

TOKEN = "t" * 32


def client_for(metrics: FakeMetrics) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = MetricsAccess(FakeMetricsReader(), SecretStr(TOKEN), 12)
    return TestClient(create_app(receiver, 4096, metrics, access))


def test_a_request_is_recorded_by_route_template_and_status() -> None:
    metrics = FakeMetrics()
    client_for(metrics).get("/healthz")
    assert metrics.http_requests == [("GET", "/healthz", 200)]


def test_a_refused_request_keeps_its_route() -> None:
    metrics = FakeMetrics()
    client_for(metrics).get("/api/v1/metrics/cohorts")
    assert metrics.http_requests == [("GET", "/api/v1/metrics/cohorts", 401)]


def test_an_unknown_path_is_recorded_as_unmatched() -> None:
    metrics = FakeMetrics()
    client_for(metrics).get("/wp-login.php?user=admin")
    assert metrics.http_requests == [("GET", "unmatched", 404)]


def test_a_wrong_method_on_a_route_is_recorded_with_that_route() -> None:
    metrics = FakeMetrics()
    client_for(metrics).get("/webhooks/github")
    assert metrics.http_requests == [("GET", "/webhooks/github", 405)]


def test_an_unknown_method_is_recorded_as_other() -> None:
    metrics = FakeMetrics()
    client_for(metrics).request("BREW", "/healthz")
    assert metrics.http_requests == [("OTHER", "/healthz", 405)]


def raising_app(metrics: FakeMetrics, error: BaseException) -> FastAPI:
    app = FastAPI()
    app.add_middleware(HttpMetricsMiddleware, metrics=metrics, stopwatch=TickingStopwatch(0.25))

    @app.get("/boom")
    async def boom() -> None:
        raise error

    return app


def test_an_unhandled_error_is_recorded_as_500_with_its_duration() -> None:
    metrics = FakeMetrics()
    with pytest.raises(RuntimeError):
        TestClient(raising_app(metrics, RuntimeError("boom"))).get("/boom")
    assert (metrics.http_requests, metrics.http_seconds) == ([("GET", "/boom", 500)], [0.25])


async def cancelled(scope: Scope, receive: Receive, send: Send) -> None:
    raise asyncio.CancelledError


async def nothing_received() -> Message:
    return {"type": "http.disconnect"}


async def nothing_sent(message: Message) -> None:
    return None


def test_a_cancelled_request_is_not_recorded() -> None:
    metrics = FakeMetrics()
    middleware = HttpMetricsMiddleware(cancelled, metrics)
    scope: Scope = {"type": "http", "method": "GET", "path": "/healthz"}
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(middleware(scope, nothing_received, nothing_sent))
    assert metrics.http_requests == []
