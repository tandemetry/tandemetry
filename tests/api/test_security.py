import pytest
from fastapi import FastAPI, Response
from fastapi.testclient import TestClient
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.api.security import SECURITY_HEADERS, SecurityHeadersMiddleware
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tests.api.fakes import NO_LIMITS, FakeMetricsReader
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher


def api_client() -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = MetricsAccess(FakeMetricsReader(), SecretStr("t" * 32), 12)
    return TestClient(
        create_app(receiver, 4096, FakeMetrics(), FakeAuditLog(), NO_LIMITS, NoOpTracer(), access)
    )


@pytest.mark.parametrize(
    ("method", "path", "status"),
    [
        ("GET", "/healthz", 200),
        ("GET", "/api/v1/metrics/cohorts", 401),
        ("POST", "/webhooks/github", 401),
        ("GET", "/nowhere", 404),
    ],
)
def test_every_response_carries_the_security_headers(method: str, path: str, status: int) -> None:
    response = api_client().request(method, path)
    assert response.status_code == status
    assert {name: response.headers.get(name) for name, _ in SECURITY_HEADERS} == dict(
        SECURITY_HEADERS
    )


def test_a_header_the_route_sets_itself_is_kept() -> None:
    app = FastAPI()
    app.add_middleware(SecurityHeadersMiddleware)

    @app.get("/cached")
    async def cached() -> Response:
        return Response(headers={"Cache-Control": "max-age=60"})

    response = TestClient(app).get("/cached")
    assert response.headers.get_list("cache-control") == ["max-age=60"]
