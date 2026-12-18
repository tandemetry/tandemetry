import pytest
from fastapi import Request
from fastapi.testclient import TestClient
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.api.rate_limit import RateLimits, client_key
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.ratelimit.gcra import InMemoryRateLimiter, Quota
from tests.api.fakes import AUTHORIZED, active_key, bearer, key_store, metrics_access
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher, ManualNanoStopwatch

WRONG_TOKEN = {"Authorization": "Bearer wrong"}
OTHER_ID = "other001"
COHORTS = "/api/v1/metrics/cohorts"
BURST = 2


def limiter(stopwatch: ManualNanoStopwatch, per_minute: int = 60) -> InMemoryRateLimiter:
    return InMemoryRateLimiter(Quota(per_minute, BURST), 100, stopwatch)


def app_for(
    limits: RateLimits, metrics: FakeMetrics, audit: FakeAuditLog | None = None
) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = metrics_access(store=key_store(active_key(), active_key(OTHER_ID)))
    return TestClient(
        create_app(receiver, 4096, metrics, audit or FakeAuditLog(), limits, NoOpTracer(), access)
    )


def client_from(
    address: str, limits: RateLimits, metrics: FakeMetrics, audit: FakeAuditLog | None = None
) -> TestClient:
    client = app_for(limits, metrics, audit)
    return TestClient(client.app, client=(address, 50000))


def both_tiers(metrics: FakeMetrics, stopwatch: ManualNanoStopwatch) -> RateLimits:
    return RateLimits(metrics, limiter(stopwatch, per_minute=120), limiter(stopwatch))


def test_an_allowed_request_reports_both_tiers() -> None:
    metrics = FakeMetrics()
    response = client_from("203.0.113.5", both_tiers(metrics, ManualNanoStopwatch()), metrics).get(
        COHORTS, headers=AUTHORIZED
    )
    assert response.status_code == 200
    assert response.headers.get_list("RateLimit-Policy") == ['"client";q=2;w=1', '"key";q=2;w=2']
    assert response.headers.get_list("RateLimit") == ['"client";r=1;t=1', '"key";r=1;t=1']


def test_a_flooding_client_gets_429_with_retry_after_before_its_token_is_checked() -> None:
    metrics = FakeMetrics()
    client = client_from("203.0.113.5", both_tiers(metrics, ManualNanoStopwatch()), metrics)
    statuses = [client.get(COHORTS, headers=WRONG_TOKEN).status_code for _ in range(3)]
    refused = client.get(COHORTS, headers=WRONG_TOKEN)
    assert statuses == [401, 401, 429]
    assert (refused.headers["Retry-After"], refused.headers["RateLimit"]) == (
        "1",
        '"client";r=0;t=1',
    )
    assert metrics.rate_limited == [(COHORTS, "client"), (COHORTS, "client")]
    assert metrics.auth_failures == [COHORTS, COHORTS]


def test_a_key_is_limited_across_client_addresses() -> None:
    metrics = FakeMetrics()
    limits = both_tiers(metrics, ManualNanoStopwatch())
    statuses = [
        client_from(address, limits, metrics).get(COHORTS, headers=AUTHORIZED).status_code
        for address in ("203.0.113.5", "203.0.113.6", "203.0.113.7")
    ]
    assert statuses == [200, 200, 429]
    assert metrics.rate_limited == [(COHORTS, "key")]


def test_each_key_has_its_own_quota() -> None:
    metrics = FakeMetrics()
    limits = RateLimits(metrics, None, limiter(ManualNanoStopwatch()))
    client = client_from("203.0.113.5", limits, metrics)
    spent = [client.get(COHORTS, headers=AUTHORIZED).status_code for _ in range(3)]
    other = client.get(COHORTS, headers=bearer(OTHER_ID)).status_code
    assert (spent, other) == ([200, 200, 429], 200)


def test_a_client_may_continue_after_waiting_the_retry_after() -> None:
    metrics, stopwatch = FakeMetrics(), ManualNanoStopwatch()
    client = client_from("203.0.113.5", both_tiers(metrics, stopwatch), metrics)
    for _ in range(BURST):
        client.get(COHORTS, headers=AUTHORIZED)
    refused = client.get(COHORTS, headers=AUTHORIZED)
    stopwatch.advance(float(refused.headers["Retry-After"]))
    assert client.get(COHORTS, headers=AUTHORIZED).status_code == 200


def test_a_refused_request_is_audited_as_429() -> None:
    metrics, audit = FakeMetrics(), FakeAuditLog()
    client = client_from("203.0.113.5", both_tiers(metrics, ManualNanoStopwatch()), metrics, audit)
    for _ in range(BURST + 1):
        client.get(COHORTS, headers=AUTHORIZED)
    assert [request.status for request in audit.requests] == [200, 200, 429]


def test_webhooks_are_never_rate_limited() -> None:
    metrics = FakeMetrics()
    client = client_from("203.0.113.5", both_tiers(metrics, ManualNanoStopwatch()), metrics)
    statuses = {client.post("/webhooks/github", content=b"{}").status_code for _ in range(10)}
    assert statuses == {401}
    assert metrics.rate_limited == []


def test_switched_off_tiers_neither_limit_nor_report() -> None:
    metrics = FakeMetrics()
    client = client_from("203.0.113.5", RateLimits(metrics, None, None), metrics)
    responses = [client.get(COHORTS, headers=AUTHORIZED) for _ in range(10)]
    assert {response.status_code for response in responses} == {200}
    assert "RateLimit" not in responses[-1].headers


def test_health_probes_are_counted_but_not_audited() -> None:
    metrics, audit = FakeMetrics(), FakeAuditLog()
    app_for(RateLimits(metrics, None, None), metrics, audit).get("/healthz")
    assert (metrics.http_requests, audit.requests) == ([("GET", "/healthz", 200)], [])


def request_from(client: tuple[str, int] | None) -> Request:
    return Request({"type": "http", "method": "GET", "path": "/", "headers": [], "client": client})


@pytest.mark.parametrize(
    ("address", "key"),
    [
        ("203.0.113.5", "203.0.113.5"),
        ("2001:db8:1:2:aaaa::1", "2001:db8:1:2::/64"),
        ("2001:db8:1:2:ffff:ffff:ffff:ffff", "2001:db8:1:2::/64"),
        ("::ffff:203.0.113.5", "203.0.113.5"),
        ("testclient", "unknown"),
    ],
)
def test_a_client_is_keyed_by_its_address_and_ipv6_by_its_network(address: str, key: str) -> None:
    assert client_key(request_from((address, 1))) == key


def test_a_request_without_a_client_address_shares_one_key() -> None:
    assert client_key(request_from(None)) == "unknown"
