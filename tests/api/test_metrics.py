from dataclasses import replace
from datetime import date, timedelta

import pytest
from fastapi.testclient import TestClient
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.attribution.engine import AttributionLabel
from tandemetry.auth.api_keys import ApiKey, KeyStoreUnavailableError, StoredKey
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.metrics.report import (
    AgentWeek,
    CohortWeek,
    MetricsUnavailableError,
    WeekRange,
)
from tests.api.fakes import (
    AUTHORIZED,
    NO_LIMITS,
    NOW,
    READER_ID,
    SECRET,
    FakeMetricsReader,
    active_key,
    bearer,
    key_store,
    metrics_access,
)
from tests.fakes import FakeApiKeyStore, FakeAuditLog, FakeMetrics, FakeRawPublisher

COHORTS = "/api/v1/metrics/cohorts"
AGENTS = "/api/v1/metrics/agents"
OPENAPI = "/api/v1/openapi.json"
THURSDAY = date(2026, 12, 10)
AGENT_WEEK = CohortWeek(
    week=date(2026, 11, 30),
    cohort=AttributionLabel.AGENT,
    pull_requests=4,
    pr_share=0.4,
    closed=3,
    merged=2,
    merge_rate=2 / 3,
    ci_failed=1,
    ci_failure_rate=0.25,
    median_hours_to_first_review=2.5,
    median_hours_to_merge=20.0,
    settled=0,
    reverted=0,
    revert_rate=None,
    reworked=0,
    rework_rate=None,
)
CLAUDE_WEEK = AgentWeek(
    week=date(2026, 11, 30),
    agent="Claude Code",
    pull_requests=3,
    pr_share=0.3,
    mixed=1,
    closed=2,
    merged=1,
    merge_rate=0.5,
    merged_autonomously=1,
    autonomy=1.0,
    ci_failed=0,
    ci_failure_rate=0.0,
    median_hours_to_first_review=None,
    median_hours_to_merge=6.0,
    settled=0,
    reverted=0,
    revert_rate=None,
    reworked=0,
    rework_rate=None,
)


class UnavailableKeyStore(FakeApiKeyStore):
    async def find(self, key_id: str) -> StoredKey | None:
        raise KeyStoreUnavailableError("connection refused")


def client_for(
    reader: FakeMetricsReader,
    store: FakeApiKeyStore | None = None,
    metrics: FakeMetrics | None = None,
    audit: FakeAuditLog | None = None,
) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = metrics_access(reader, store, lambda: THURSDAY)
    return TestClient(
        create_app(
            receiver,
            4096,
            metrics or FakeMetrics(),
            audit or FakeAuditLog(),
            NO_LIMITS,
            NoOpTracer(),
            access,
        )
    )


@pytest.mark.parametrize("path", [COHORTS, AGENTS, OPENAPI])
@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer wrong"},
        {"Authorization": f"Basic tdm_{READER_ID}_{SECRET}"},
        bearer("unknown1"),
        bearer(READER_ID, "x" * 32),
    ],
)
def test_a_missing_malformed_or_unknown_key_is_unauthorized(
    path: str, headers: dict[str, str]
) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(path, params={"from": "x"}, headers=headers)
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert reader.ranges == []


@pytest.mark.parametrize(
    "key",
    [
        replace(active_key(), expires_at=NOW),
        replace(active_key(), revoked_at=NOW - timedelta(hours=1)),
    ],
)
def test_an_expired_or_revoked_key_is_unauthorized(key: ApiKey) -> None:
    store = key_store(key)
    assert (
        client_for(FakeMetricsReader(), store).get(COHORTS, headers=AUTHORIZED).status_code == 401
    )


@pytest.mark.parametrize("path", [COHORTS, AGENTS, OPENAPI])
def test_a_key_without_the_metrics_scope_is_forbidden(path: str) -> None:
    reader = FakeMetricsReader()
    store = key_store(active_key(scopes=frozenset()))
    response = client_for(reader, store).get(path, headers=AUTHORIZED)
    assert response.status_code == 403
    assert reader.ranges == []


def test_a_forbidden_key_is_audited_by_id_and_counted_as_an_auth_failure() -> None:
    metrics, audit = FakeMetrics(), FakeAuditLog()
    store = key_store(active_key(scopes=frozenset()))
    client_for(FakeMetricsReader(), store, metrics, audit).get(COHORTS, headers=AUTHORIZED)
    [request] = audit.requests
    assert (request.status, request.principal) == (403, READER_ID)
    assert metrics.auth_failures == [COHORTS]


def test_an_unavailable_key_store_is_reported() -> None:
    reader = FakeMetricsReader()
    response = client_for(reader, UnavailableKeyStore()).get(COHORTS, headers=AUTHORIZED)
    assert response.status_code == 503
    assert reader.ranges == []


def test_a_request_records_the_use_of_its_key() -> None:
    store = key_store(active_key())
    client_for(FakeMetricsReader(), store).get(COHORTS, headers=AUTHORIZED)
    assert store.keys[READER_ID].last_used_at == NOW


def test_cohort_weeks_of_the_default_range() -> None:
    reader = FakeMetricsReader(cohort_rows=[AGENT_WEEK])
    response = client_for(reader).get(COHORTS, headers=AUTHORIZED)
    assert response.status_code == 200
    assert response.json() == {
        "from": "2026-09-21",
        "to": "2026-12-07",
        "repo": None,
        "weeks": [AGENT_WEEK.model_dump(mode="json")],
    }
    assert response.json()["weeks"][0]["revert_rate"] is None
    assert reader.ranges == [WeekRange(start=date(2026, 9, 21), end=date(2026, 12, 7))]


def test_agent_weeks_of_the_default_range() -> None:
    reader = FakeMetricsReader(agent_rows=[CLAUDE_WEEK])
    response = client_for(reader).get(AGENTS, headers=AUTHORIZED)
    assert response.status_code == 200
    assert response.json() == {
        "from": "2026-09-21",
        "to": "2026-12-07",
        "repo": None,
        "weeks": [CLAUDE_WEEK.model_dump(mode="json")],
    }
    assert response.json()["weeks"][0]["median_hours_to_first_review"] is None
    assert reader.ranges == [WeekRange(start=date(2026, 9, 21), end=date(2026, 12, 7))]


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
def test_the_requested_range_snaps_to_mondays(path: str) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(
        path, params={"from": "2026-11-04", "to": "2026-11-22"}, headers=AUTHORIZED
    )
    assert response.json() == {"from": "2026-11-02", "to": "2026-11-16", "repo": None, "weeks": []}


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
@pytest.mark.parametrize(
    "params",
    [{"from": "2026-12-14", "to": "2026-12-01"}, {"from": "December"}, {"to": "0001-01-03"}],
)
def test_an_invalid_range_is_rejected(path: str, params: dict[str, str]) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(path, params=params, headers=AUTHORIZED)
    assert response.status_code == 422
    assert reader.ranges == []


@pytest.mark.parametrize(
    ("params", "message"),
    [({"from": "2026-12-14", "to": "2026-12-01"}, "from is after to"), ({"to": "0001-01-03"}, "")],
)
def test_a_range_error_points_at_the_query_as_a_whole(params: dict[str, str], message: str) -> None:
    response = client_for(FakeMetricsReader()).get(COHORTS, params=params, headers=AUTHORIZED)
    [error] = response.json()["detail"]
    assert error["loc"] == ["query"]
    assert message in error["msg"]


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
def test_a_repository_reaches_the_reader_and_the_report(path: str) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(path, params={"repo": "Acme/my.repo_1"}, headers=AUTHORIZED)
    assert response.json()["repo"] == "Acme/my.repo_1"
    assert reader.repos == ["Acme/my.repo_1"]


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
def test_without_a_repository_all_are_read(path: str) -> None:
    reader = FakeMetricsReader()
    client_for(reader).get(path, headers=AUTHORIZED)
    assert reader.repos == [None]


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
@pytest.mark.parametrize("repo", ["acme", "acme/widgets/x", "acme widgets/x", "a/" + "b" * 140])
def test_a_malformed_repository_is_rejected(path: str, repo: str) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(path, params={"repo": repo}, headers=AUTHORIZED)
    assert response.status_code == 422
    assert reader.repos == []


@pytest.mark.parametrize("path", [COHORTS, AGENTS])
def test_an_unavailable_store_is_reported(path: str) -> None:
    reader = FakeMetricsReader(error=MetricsUnavailableError("down"))
    assert client_for(reader).get(path, headers=AUTHORIZED).status_code == 503


def test_openapi_describes_only_the_metrics() -> None:
    schema = client_for(FakeMetricsReader()).get(OPENAPI, headers=AUTHORIZED).json()
    assert list(schema["paths"]) == [COHORTS, AGENTS]
    for path in (COHORTS, AGENTS):
        parameters = schema["paths"][path]["get"]["parameters"]
        assert {parameter["name"] for parameter in parameters} == {"from", "to", "repo"}
    assert schema["components"]["securitySchemes"] == {
        "HTTPBearer": {"type": "http", "scheme": "bearer"}
    }


@pytest.mark.parametrize("model", [CohortWeek, AgentWeek])
def test_metric_rows_name_no_individual(model: type[CohortWeek | AgentWeek]) -> None:
    assert not {"author", "reviewer", "login", "user"} & set(model.model_fields)
