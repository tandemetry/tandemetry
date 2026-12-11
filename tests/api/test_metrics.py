from collections.abc import Sequence
from datetime import date

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.api.metrics import MetricsAccess
from tandemetry.attribution.engine import AttributionLabel
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.metrics.report import (
    CohortWeek,
    MetricsUnavailableError,
    WeekRange,
)
from tests.api.test_app import FakeRawPublisher

TOKEN = "t" * 32
AUTHORIZED = {"Authorization": f"Bearer {TOKEN}"}
COHORTS = "/api/v1/metrics/cohorts"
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


class FakeMetricsReader:
    def __init__(self, rows: Sequence[CohortWeek] = (), error: Exception | None = None) -> None:
        self._rows = rows
        self._error = error
        self.ranges: list[WeekRange] = []

    async def cohort_weeks(self, weeks: WeekRange) -> Sequence[CohortWeek]:
        self.ranges.append(weeks)
        if self._error is not None:
            raise self._error
        return self._rows


def client_for(reader: FakeMetricsReader | None) -> TestClient:
    receiver = WebhookReceiver(WebhookSignature(SecretStr("key")), FakeRawPublisher())
    access = (
        None if reader is None else MetricsAccess(reader, SecretStr(TOKEN), 12, lambda: THURSDAY)
    )
    return TestClient(create_app(receiver, 4096, access))


@pytest.mark.parametrize("path", [COHORTS, OPENAPI])
def test_without_access_the_metrics_do_not_exist(path: str) -> None:
    assert client_for(None).get(path, headers=AUTHORIZED).status_code == 404


@pytest.mark.parametrize("path", [COHORTS, OPENAPI])
@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": f"Basic {TOKEN}"}],
)
def test_a_missing_or_wrong_token_is_unauthorized(path: str, headers: dict[str, str]) -> None:
    response = client_for(FakeMetricsReader()).get(path, params={"from": "x"}, headers=headers)
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"


def test_cohort_weeks_of_the_default_range() -> None:
    reader = FakeMetricsReader([AGENT_WEEK])
    response = client_for(reader).get(COHORTS, headers=AUTHORIZED)
    assert response.status_code == 200
    assert response.json() == {
        "from": "2026-09-21",
        "to": "2026-12-07",
        "weeks": [AGENT_WEEK.model_dump(mode="json")],
    }
    assert response.json()["weeks"][0]["revert_rate"] is None
    assert reader.ranges == [WeekRange(start=date(2026, 9, 21), end=date(2026, 12, 7))]


def test_the_requested_range_snaps_to_mondays() -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(
        COHORTS, params={"from": "2026-11-04", "to": "2026-11-22"}, headers=AUTHORIZED
    )
    assert response.json() == {"from": "2026-11-02", "to": "2026-11-16", "weeks": []}


@pytest.mark.parametrize(
    "params",
    [{"from": "2026-12-14", "to": "2026-12-01"}, {"from": "December"}, {"to": "0001-01-03"}],
)
def test_an_invalid_range_is_rejected(params: dict[str, str]) -> None:
    reader = FakeMetricsReader()
    response = client_for(reader).get(COHORTS, params=params, headers=AUTHORIZED)
    assert response.status_code == 422
    assert reader.ranges == []


def test_an_unavailable_store_is_reported() -> None:
    reader = FakeMetricsReader(error=MetricsUnavailableError("down"))
    assert client_for(reader).get(COHORTS, headers=AUTHORIZED).status_code == 503


def test_openapi_describes_only_the_metrics() -> None:
    schema = client_for(FakeMetricsReader()).get(OPENAPI, headers=AUTHORIZED).json()
    assert list(schema["paths"]) == [COHORTS]
    assert schema["components"]["securitySchemes"] == {
        "HTTPBearer": {"type": "http", "scheme": "bearer"}
    }


def test_cohort_weeks_name_no_individual() -> None:
    assert not {"author", "reviewer", "login", "user"} & set(CohortWeek.model_fields)
