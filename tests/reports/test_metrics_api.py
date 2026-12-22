import asyncio
from collections.abc import Callable
from datetime import date

import httpx
import pytest
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.api.app import create_app
from tandemetry.attribution.engine import AttributionLabel
from tandemetry.metrics.report import MetricsReader, MetricsUnavailableError, WeekRange
from tandemetry.reports.metrics_api import HttpMetricsReader, http_metrics_reader
from tandemetry.settings import ReportSettings
from tests.api.fakes import AUTHORIZED, NO_LIMITS, FakeMetricsReader, bearer, metrics_access
from tests.fakes import FakeAuditLog, FakeMetrics, FakeRawPublisher, webhook_receiver
from tests.reports.builders import ACTIVITY_WEEK, OUTCOME_WEEK, agent_week, cohort_week

API_URL = "http://serve.test"
WEEKS = WeekRange(start=OUTCOME_WEEK, end=ACTIVITY_WEEK)
Handler = Callable[[httpx.Request], httpx.Response]


async def read(transport: httpx.AsyncBaseTransport, headers: dict[str, str] = AUTHORIZED) -> object:
    async with httpx.AsyncClient(base_url=API_URL, transport=transport, headers=headers) as http:
        return await HttpMetricsReader(http).cohort_weeks(WEEKS, None)


def failure_of(handler: Handler, headers: dict[str, str] = AUTHORIZED) -> str:
    with pytest.raises(MetricsUnavailableError) as failure:
        asyncio.run(read(httpx.MockTransport(handler), headers))
    assert failure.value.__cause__ is None
    return str(failure.value)


def test_the_real_api_answers_what_the_reader_expects() -> None:
    cohorts = [cohort_week(ACTIVITY_WEEK, AttributionLabel.AGENT, settled=3)]
    agents = [agent_week("Claude Code", 4)]
    stored = FakeMetricsReader(cohorts, agents)
    app = create_app(
        webhook_receiver("unused-key", FakeRawPublisher()),
        1024,
        FakeMetrics(),
        FakeAuditLog(),
        NO_LIMITS,
        NoOpTracer(),
        metrics_access(stored),
    )

    async def both() -> tuple[object, object]:
        async with httpx.AsyncClient(
            base_url=API_URL, transport=httpx.ASGITransport(app), headers=AUTHORIZED
        ) as http:
            reader: MetricsReader = HttpMetricsReader(http)
            return (
                await reader.cohort_weeks(WEEKS, None),
                await reader.agent_weeks(WEEKS, "acme/web"),
            )

    assert asyncio.run(both()) == (cohorts, agents)
    assert stored.ranges == [WEEKS, WEEKS]
    assert stored.repos == [None, "acme/web"]


@pytest.mark.parametrize(
    ("status", "message"),
    [
        (401, "HTTP 401, the key is unknown, expired, revoked or lacks metrics:read"),
        (403, "HTTP 403, the key is unknown, expired, revoked or lacks metrics:read"),
        (429, "HTTP 429"),
        (503, "HTTP 503"),
        (307, "HTTP 307"),
    ],
)
def test_a_refusal_names_the_status(status: int, message: str) -> None:
    failure = failure_of(lambda request: httpx.Response(status, text="body"))
    assert failure == f"/api/v1/metrics/cohorts: {message}"


@pytest.mark.parametrize("body", ["<html>", '{"weeks": [{"cohort": "agent"}]}'])
def test_an_answer_that_is_not_a_report_is_refused(body: str) -> None:
    failure = failure_of(lambda request: httpx.Response(200, text=body))
    assert failure == "/api/v1/metrics/cohorts: not a metrics report"


def test_a_lost_connection_names_only_its_kind() -> None:
    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route", request=request)

    assert failure_of(broken) == "/api/v1/metrics/cohorts: ConnectError"


def test_a_key_that_cannot_be_a_header_is_not_shown() -> None:
    async def read_over_http() -> None:
        async with await asyncio.start_server(lambda reader, writer: None, "127.0.0.1") as server:
            host, port = server.sockets[0].getsockname()
            settings = ReportSettings.model_validate(
                {"api_url": f"http://{host}:{port}", "api_key": "hidden\n"}
            )
            async with http_metrics_reader(settings) as reader:
                await reader.cohort_weeks(WEEKS, None)

    with pytest.raises(MetricsUnavailableError) as failure:
        asyncio.run(read_over_http())
    assert str(failure.value) == "/api/v1/metrics/cohorts: LocalProtocolError"


def test_the_configured_key_and_url_are_used() -> None:
    settings = ReportSettings.model_validate(
        {
            "api_url": "http://serve.test:8000",
            "api_key": bearer("reader01")["Authorization"].removeprefix("Bearer "),
        }
    )

    async def configured() -> tuple[str, str]:
        async with http_metrics_reader(settings) as reader:
            http = reader._http
            return http.headers["Authorization"], str(http.base_url)

    assert asyncio.run(configured()) == (AUTHORIZED["Authorization"], "http://serve.test:8000/")


def test_a_key_outside_ascii_is_left_for_the_api_to_refuse() -> None:
    async def opened() -> None:
        async with http_metrics_reader(ReportSettings(api_key=SecretStr("tdm\u2013key"))):
            return

    asyncio.run(opened())


def test_the_weeks_are_sent_as_their_mondays() -> None:
    seen: list[dict[str, str]] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.url.params))
        return httpx.Response(200, json={"from": "2026-11-30", "to": "2026-12-14", "weeks": []})

    asyncio.run(read(httpx.MockTransport(answer)))
    assert seen == [{"from": str(date(2026, 11, 30)), "to": str(date(2026, 12, 14))}]
