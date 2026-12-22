import asyncio

import httpx
import pytest

from tandemetry.ingest.github.ports import GitHubApiError, GitHubUnavailableError
from tandemetry.ingest.github.transport import GitHubTransport
from tests.fakes import FakeMetrics
from tests.ingest.github.support import NOW

API_URL = "https://api.github.test"


def send(handler: httpx.MockTransport, metrics: FakeMetrics) -> None:
    async def run() -> None:
        async with httpx.AsyncClient(base_url=API_URL, transport=handler) as http:
            await GitHubTransport(http, metrics, clock=lambda: NOW).send("GET", "/repos/o/r", "t")

    asyncio.run(run())


def answering(status: int) -> httpx.MockTransport:
    return httpx.MockTransport(lambda request: httpx.Response(status, json={}))


def test_a_response_is_recorded_by_status() -> None:
    metrics = FakeMetrics()
    send(answering(200), metrics)
    assert metrics.github_statuses == [200]


@pytest.mark.parametrize(
    ("status", "error"), [(401, GitHubApiError), (502, GitHubUnavailableError)]
)
def test_a_failed_response_is_recorded_before_it_raises(
    status: int, error: type[GitHubApiError]
) -> None:
    metrics = FakeMetrics()
    with pytest.raises(error):
        send(answering(status), metrics)
    assert metrics.github_statuses == [status]


def test_a_followed_redirect_is_recorded_as_its_own_request() -> None:
    def renamed(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/repos/o/r":
            return httpx.Response(301, headers={"Location": f"{API_URL}/repositories/1"})
        return httpx.Response(200, json={})

    metrics = FakeMetrics()
    send(httpx.MockTransport(renamed), metrics)
    assert metrics.github_statuses == [301, 200]


def test_no_response_is_recorded_without_a_status() -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    metrics = FakeMetrics()
    with pytest.raises(GitHubUnavailableError):
        send(httpx.MockTransport(refuse), metrics)
    assert metrics.github_statuses == [None]
