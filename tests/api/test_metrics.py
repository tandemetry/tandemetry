from datetime import date

import pytest
from fastapi.testclient import TestClient
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.attribution.engine import AttributionLabel
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.metrics.report import (
    AgentWeek,
    CohortWeek,
    MetricsUnavailableError,
    WeekRange,
)
from tests.api.fakes import NO_LIMITS, FakeMetricsReader
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher

TOKEN = "t" * 32
AUTHORIZED = {"Authorization": f"Bearer {TOKEN}"}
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


def client_for(reader: FakeMetricsReader | None) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = (
        None if reader is None else MetricsAccess(reader, SecretStr(TOKEN), 12, lambda: THURSDAY)
    )
    return TestClient(
        create_app(receiver, 4096, FakeMetrics(), FakeAuditLog(), NO_LIMITS, NoOpTracer(), access)
    )


@pytest.mark.parametrize("path", [COHORTS, AGENTS, OPENAPI])
def test_without_access_the_metrics_do_not_exist(path: str) -> None:
    assert client_for(None).get(path, headers=AUTHORIZED).status_code == 404


@pytest.mark.parametrize("path", [COHORTS, AGENTS, OPENAPI])
@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": f"Basic {TOKEN}"}],
)
def test_a_missing_or_wrong_token_is_unauthorized(path: str, headers: dict[str, str]) -> None:
    response = client_for(FakeMetricsReader()).get(path, params={"from": "x"}, headers=headers)
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"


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
