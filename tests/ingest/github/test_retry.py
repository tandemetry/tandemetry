import asyncio
from datetime import timedelta

import pytest

from tandemetry.ingest.github.ports import (
    GitHubApiError,
    GitHubRateLimitedError,
    GitHubUnavailableError,
)
from tandemetry.ingest.github.retry import GitHubRetry, GitHubStalledError
from tests.fakes import AdvancingClock, FakeMetrics
from tests.ingest.github.support import NOW, RETRY


class ScriptedRequest:
    def __init__(self, *failures: GitHubApiError) -> None:
        self._failures = list(failures)
        self.calls = 0

    async def __call__(self) -> str:
        self.calls += 1
        if self._failures:
            raise self._failures.pop(0)
        return "done"


def call(
    request: ScriptedRequest, clock: AdvancingClock, metrics: FakeMetrics | None = None
) -> str:
    retry = GitHubRetry(RETRY, metrics or FakeMetrics(), clock.sleep, clock)
    return asyncio.run(retry.call(request, retry.deadline()))


def test_success_returns_the_result_without_waiting() -> None:
    clock, request = AdvancingClock(NOW), ScriptedRequest()
    assert (call(request, clock), request.calls, clock.waits) == ("done", 1, [])


def test_rate_limit_is_waited_out_until_reset() -> None:
    clock = AdvancingClock(NOW)
    request = ScriptedRequest(GitHubRateLimitedError(NOW + timedelta(seconds=90)))
    assert (call(request, clock), request.calls, clock.waits) == ("done", 2, [90.0])


def test_transient_failures_back_off_exponentially_up_to_the_cap() -> None:
    clock = AdvancingClock(NOW)
    request = ScriptedRequest(*(GitHubUnavailableError("HTTP 502") for _ in range(4)))
    assert (call(request, clock), clock.waits) == ("done", [1.0, 2.0, 4.0, 4.0])


def test_other_failures_are_not_retried() -> None:
    clock, request = AdvancingClock(NOW), ScriptedRequest(GitHubApiError("HTTP 401"))
    with pytest.raises(GitHubApiError, match="401"):
        call(request, clock)
    assert (request.calls, clock.waits) == (1, [])


def test_request_that_would_outlast_the_deadline_stalls() -> None:
    clock = AdvancingClock(NOW)
    request = ScriptedRequest(*(GitHubRateLimitedError(NOW + timedelta(days=1)) for _ in range(3)))
    with pytest.raises(GitHubStalledError, match="900s"):
        call(request, clock)
    assert clock.waits == [600.0]


@pytest.mark.parametrize(("until_reset", "wait"), [(-5.0, 1.0), (30.0, 30.0), (7200.0, 600.0)])
def test_rate_limit_wait_is_clamped(until_reset: float, wait: float) -> None:
    assert RETRY.rate_limit_wait(until_reset) == wait


def test_backoff_stays_finite_after_many_attempts() -> None:
    assert RETRY.backoff(10_000) == RETRY.max_s


def test_only_rate_limit_waits_are_recorded() -> None:
    clock, metrics = AdvancingClock(NOW), FakeMetrics()
    request = ScriptedRequest(
        GitHubUnavailableError("HTTP 502"), GitHubRateLimitedError(NOW + timedelta(seconds=90))
    )
    call(request, clock, metrics)
    assert (clock.waits, metrics.rate_limit_waits) == ([1.0, 89.0], [89.0])


def test_a_wait_past_the_deadline_is_not_recorded() -> None:
    clock, metrics = AdvancingClock(NOW), FakeMetrics()
    request = ScriptedRequest(*(GitHubRateLimitedError(NOW + timedelta(days=1)) for _ in range(3)))
    with pytest.raises(GitHubStalledError):
        call(request, clock, metrics)
    assert metrics.rate_limit_waits == [600.0]
