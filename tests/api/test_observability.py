import asyncio
import hashlib
import hmac
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from opentelemetry.trace import NoOpTracer
from starlette.types import Message, Receive, Scope, Send

from tandemetry.api.app import create_app
from tandemetry.api.observability import AnsweredRequest, RequestRecordingMiddleware
from tests.api.fakes import AUTHORIZED, NO_LIMITS, READER_ID, SECRET, metrics_access
from tests.fakes import (
    FakeAuditLog,
    FakeMetrics,
    FakeRawPublisher,
    TickingStopwatch,
    webhook_receiver,
)

WEBHOOK_KEY = "key"
CLIENT = "testclient"


def client_for(metrics: FakeMetrics, audit: FakeAuditLog | None = None) -> TestClient:
    receiver = webhook_receiver(WEBHOOK_KEY, FakeRawPublisher())
    return TestClient(
        create_app(
            receiver,
            4096,
            metrics,
            audit or FakeAuditLog(),
            NO_LIMITS,
            NoOpTracer(),
            metrics_access(),
        )
    )


def signed(body: bytes) -> dict[str, str]:
    digest = hmac.new(WEBHOOK_KEY.encode(), body, hashlib.sha256).hexdigest()
    return {"X-GitHub-Event": "ping", "X-Hub-Signature-256": f"sha256={digest}"}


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


def test_a_refused_credential_counts_as_an_auth_failure_by_route() -> None:
    metrics = FakeMetrics()
    client = client_for(metrics)
    client.get("/api/v1/metrics/cohorts", headers={"Authorization": "Bearer wrong"})
    client.post("/webhooks/github", content=b"{}", headers={"X-Hub-Signature-256": "sha256=0"})
    client.get("/healthz")
    assert metrics.auth_failures == ["/api/v1/metrics/cohorts", "/webhooks/github"]


def only_request(audit: FakeAuditLog) -> AnsweredRequest:
    [request] = audit.requests
    return request


def test_an_anonymous_request_is_audited_without_a_principal() -> None:
    audit = FakeAuditLog()
    client_for(FakeMetrics(), audit).get("/api/v1/metrics/cohorts?repo=a/b")
    request = only_request(audit)
    assert (request.route, request.status, request.principal, request.client) == (
        "/api/v1/metrics/cohorts",
        401,
        None,
        CLIENT,
    )


def test_a_metrics_request_is_audited_as_its_key_id_never_the_secret() -> None:
    audit = FakeAuditLog()
    client_for(FakeMetrics(), audit).get("/api/v1/metrics/cohorts", headers=AUTHORIZED)
    request = only_request(audit)
    assert (request.status, request.principal) == (200, READER_ID)
    assert SECRET not in repr(request)


def test_a_signed_webhook_is_audited_as_github() -> None:
    audit = FakeAuditLog()
    client_for(FakeMetrics(), audit).post("/webhooks/github", content=b"{}", headers=signed(b"{}"))
    assert only_request(audit).principal == "github-webhook"


def test_a_signed_but_invalid_webhook_is_still_audited_as_github() -> None:
    audit = FakeAuditLog()
    body = b"not json"
    headers = signed(body) | {"X-GitHub-Event": "pull_request"}
    client_for(FakeMetrics(), audit).post("/webhooks/github", content=body, headers=headers)
    request = only_request(audit)
    assert (request.status, request.principal) == (400, "github-webhook")


def test_a_badly_signed_webhook_has_no_principal() -> None:
    audit = FakeAuditLog()
    headers = {"X-GitHub-Event": "ping", "X-Hub-Signature-256": "sha256=0"}
    client_for(FakeMetrics(), audit).post("/webhooks/github", content=b"{}", headers=headers)
    request = only_request(audit)
    assert (request.status, request.principal) == (401, None)


def raising_app(metrics: FakeMetrics, error: BaseException) -> FastAPI:
    app = FastAPI()
    app.add_middleware(
        RequestRecordingMiddleware,
        metrics=metrics,
        audit=FakeAuditLog(),
        stopwatch=TickingStopwatch(0.25),
    )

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
    middleware = RequestRecordingMiddleware(cancelled, metrics, FakeAuditLog())
    scope: Scope = {"type": "http", "method": "GET", "path": "/healthz"}
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(middleware(scope, nothing_received, nothing_sent))
    assert metrics.http_requests == []


def test_a_replayed_webhook_is_answered_202_and_marked_in_the_audit_log() -> None:
    audit = FakeAuditLog()
    client = client_for(FakeMetrics(), audit)
    body = (Path(__file__).parents[1] / "ingest" / "github" / "fixtures" / "push.json").read_bytes()
    headers = signed(body) | {"X-GitHub-Event": "push", "X-GitHub-Delivery": "delivery-1"}
    statuses = [client.post("/webhooks/github", content=body, headers=headers).status_code]
    statuses.append(client.post("/webhooks/github", content=body, headers=headers).status_code)
    assert statuses == [202, 202]
    assert [request.replayed for request in audit.requests] == [False, True]
