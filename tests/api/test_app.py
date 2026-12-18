import hashlib
import hmac
import json
from pathlib import Path

import httpx2
import pytest
from aiokafka.errors import KafkaConnectionError
from fastapi.testclient import TestClient
from opentelemetry import trace
from opentelemetry.trace import NoOpTracer, ProxyTracerProvider, SpanKind, StatusCode, Tracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.events.kafka import KafkaRepositoryPublisher
from tandemetry.ingest.github.ports import RawWebhookPublisher
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tests.api.fakes import NO_LIMITS, metrics_access
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher, FakeSender, RecordedSpans

WEBHOOK_KEY = "app-test-key"
MAX_BODY_BYTES = 4096
FIXTURES = Path(__file__).parents[1] / "ingest" / "github" / "fixtures"


def client_for(publisher: RawWebhookPublisher, tracer: Tracer | None = None) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr(WEBHOOK_KEY)), publisher)
    return TestClient(
        create_app(
            receiver,
            MAX_BODY_BYTES,
            FakeMetrics(),
            FakeAuditLog(),
            NO_LIMITS,
            tracer or NoOpTracer(),
            metrics_access(),
        )
    )


def headers(event: str, body: bytes, signed: bool = True) -> dict[str, str]:
    result = {"X-GitHub-Event": event, "X-GitHub-Delivery": "delivery-1"}
    if signed:
        digest = hmac.new(WEBHOOK_KEY.encode(), body, hashlib.sha256).hexdigest()
        result["X-Hub-Signature-256"] = f"sha256={digest}"
    return result


def deliver(client: TestClient, event: str, body: bytes) -> httpx2.Response:
    response: httpx2.Response = client.post(
        "/webhooks/github", content=body, headers=headers(event, body)
    )
    return response


@pytest.fixture
def pull_request_body() -> bytes:
    return (FIXTURES / "pull_request.json").read_bytes()


def test_health_probe_answers() -> None:
    response = client_for(FakeRawPublisher()).get("/healthz")
    assert (response.status_code, response.json()) == (200, {"status": "ok"})


def test_signed_delivery_is_accepted_and_published(pull_request_body: bytes) -> None:
    publisher = FakeRawPublisher()
    response = client_for(publisher).post(
        "/webhooks/github",
        content=pull_request_body,
        headers=headers("pull_request", pull_request_body),
    )
    assert response.status_code == 202
    [published] = publisher.published
    assert (published.delivery_id, published.event, published.repo_id) == (
        "delivery-1",
        "pull_request",
        1296269,
    )


def test_unsigned_delivery_is_unauthorized(pull_request_body: bytes) -> None:
    publisher = FakeRawPublisher()
    response = client_for(publisher).post(
        "/webhooks/github",
        content=pull_request_body,
        headers=headers("pull_request", pull_request_body, signed=False),
    )
    assert response.status_code == 401
    assert publisher.published == []


def test_ping_is_acknowledged_without_publishing() -> None:
    body = (FIXTURES / "ping.json").read_bytes()
    publisher = FakeRawPublisher()
    response = deliver(client_for(publisher), "ping", body)
    assert response.status_code == 204
    assert publisher.published == []


def test_signed_malformed_delivery_is_rejected_without_echo() -> None:
    body = json.dumps({"action": "opened", "secret_field": "customer text"}).encode()
    response = deliver(client_for(FakeRawPublisher()), "pull_request", body)
    assert response.status_code == 400
    assert response.content == b""


def test_kafka_failure_is_reported_as_unavailable(pull_request_body: bytes) -> None:
    publisher = FakeRawPublisher(KafkaConnectionError())
    response = client_for(publisher).post(
        "/webhooks/github",
        content=pull_request_body,
        headers=headers("pull_request", pull_request_body),
    )
    assert response.status_code == 503


def test_oversized_delivery_is_rejected_before_publishing() -> None:
    publisher = FakeRawPublisher()
    body = b"x" * (MAX_BODY_BYTES + 1)
    response = deliver(client_for(publisher), "pull_request", body)
    assert response.status_code == 413
    assert publisher.published == []


def test_oversized_stream_without_length_is_rejected() -> None:
    publisher = FakeRawPublisher()
    chunks = iter([b"x" * MAX_BODY_BYTES, b"x"])
    response = client_for(publisher).post(
        "/webhooks/github", content=chunks, headers={"X-GitHub-Event": "pull_request"}
    )
    assert response.status_code == 413
    assert publisher.published == []


def test_the_framework_never_configures_global_telemetry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FASTAPI_OTEL_AUTO_CONFIGURE", "true")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:9")
    with client_for(FakeRawPublisher()) as client:
        assert client.get("/healthz").status_code == 200
    assert isinstance(trace.get_tracer_provider(), ProxyTracerProvider)


def test_a_delivery_is_a_new_trace_whose_raw_record_carries_the_send_span(
    pull_request_body: bytes,
) -> None:
    spans, sender = RecordedSpans(), FakeSender()
    publisher = KafkaRepositoryPublisher[RawWebhook](
        sender, "raw.github", FakeMetrics(), spans.tracer
    )
    foreign = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    response = client_for(publisher, spans.tracer).post(
        "/webhooks/github",
        content=pull_request_body,
        headers={**headers("pull_request", pull_request_body), "traceparent": foreign},
    )
    assert response.status_code == 202
    server, send = spans.one("POST /webhooks/github"), spans.one("send raw.github")
    assert (server.kind, server.parent) == (SpanKind.SERVER, None)
    assert server.attributes == {
        "http.request.method": "POST",
        "http.route": "/webhooks/github",
        "github.event": "pull_request",
        "github.delivery": "delivery-1",
        "http.response.status_code": 202,
    }
    assert send.parent == server.context
    [(_, _, _, [(name, value)])] = sender.sent
    assert name == "traceparent"
    assert value.decode().split("-")[1:3] == [
        f"{send.context.trace_id:032x}",
        f"{send.context.span_id:016x}",
    ]


def test_a_delivery_kafka_refuses_is_a_failed_span(pull_request_body: bytes) -> None:
    spans = RecordedSpans()
    client = client_for(FakeRawPublisher(KafkaConnectionError()), spans.tracer)
    deliver(client, "pull_request", pull_request_body)
    server = spans.one("POST /webhooks/github")
    assert server.attributes is not None
    assert (server.status.status_code, server.attributes["http.response.status_code"]) == (
        StatusCode.ERROR,
        503,
    )


def test_a_refused_signature_is_answered_in_its_span(pull_request_body: bytes) -> None:
    spans = RecordedSpans()
    client = client_for(FakeRawPublisher(), spans.tracer)
    client.post(
        "/webhooks/github",
        content=pull_request_body,
        headers=headers("pull_request", pull_request_body, signed=False),
    )
    server = spans.one("POST /webhooks/github")
    assert server.attributes is not None
    assert (server.status.status_code, server.attributes["http.response.status_code"]) == (
        StatusCode.UNSET,
        401,
    )
