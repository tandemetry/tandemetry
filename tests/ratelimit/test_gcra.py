import asyncio

import pytest

from tandemetry.ratelimit.gcra import Decision, InMemoryRateLimiter, Quota
from tests.fakes import ManualNanoStopwatch

QUOTA = Quota(per_minute=60, burst=3)
SECOND = 1_000_000_000
INEXACT_RATES = [7, 13, 90, 100, 199]
BURSTS = [1, 2, 3, 20, 50]


def limiter(
    quota: Quota = QUOTA, max_keys: int = 100
) -> tuple[InMemoryRateLimiter, ManualNanoStopwatch]:
    stopwatch = ManualNanoStopwatch()
    return InMemoryRateLimiter(quota, max_keys, stopwatch), stopwatch


def acquire(limiter: InMemoryRateLimiter, key: str = "k") -> Decision:
    return asyncio.run(limiter.acquire(key))


def test_a_quota_spaces_requests_and_refills_in_its_window() -> None:
    quota = Quota(per_minute=120, burst=20)
    assert (quota.interval_ns, quota.window_ns) == (SECOND // 2, 10 * SECOND)


@pytest.mark.parametrize(("per_minute", "burst"), [(0, 1), (1, 0)])
def test_an_empty_quota_is_rejected(per_minute: int, burst: int) -> None:
    with pytest.raises(ValueError, match="at least one"):
        Quota(per_minute, burst)


def test_a_burst_passes_at_once_counting_down_then_is_refused() -> None:
    rate_limiter, _ = limiter()
    decisions = [acquire(rate_limiter) for _ in range(4)]
    assert [(d.allowed, d.remaining) for d in decisions] == [
        (True, 2),
        (True, 1),
        (True, 0),
        (False, 0),
    ]
    assert decisions[-1].retry_after_ns == SECOND


@pytest.mark.parametrize("per_minute", INEXACT_RATES)
@pytest.mark.parametrize("burst", BURSTS)
def test_exactly_the_burst_passes_at_any_rate(per_minute: int, burst: int) -> None:
    rate_limiter, _ = limiter(Quota(per_minute, burst))
    decisions = [acquire(rate_limiter) for _ in range(burst + 1)]
    assert [d.remaining for d in decisions] == [*range(burst - 1, -1, -1), 0]
    assert [d.allowed for d in decisions] == [True] * burst + [False]


@pytest.mark.parametrize("per_minute", INEXACT_RATES)
def test_the_sustained_rate_always_passes_at_any_rate(per_minute: int) -> None:
    quota = Quota(per_minute, burst=1)
    rate_limiter, stopwatch = limiter(quota)
    for _ in range(500):
        assert acquire(rate_limiter).allowed
        stopwatch.advance_ns(quota.interval_ns)


def test_waiting_exactly_the_retry_after_is_enough_and_a_moment_less_is_not() -> None:
    rate_limiter, stopwatch = limiter(Quota(per_minute=7, burst=3))
    for _ in range(3):
        acquire(rate_limiter)
    retry_after_ns = acquire(rate_limiter).retry_after_ns
    stopwatch.advance_ns(retry_after_ns - 1)
    assert not acquire(rate_limiter).allowed
    stopwatch.advance_ns(1)
    assert acquire(rate_limiter).allowed


def test_refused_requests_spend_nothing() -> None:
    rate_limiter, stopwatch = limiter()
    for _ in range(3):
        acquire(rate_limiter)
    for _ in range(50):
        acquire(rate_limiter)
    stopwatch.advance(1.0)
    assert acquire(rate_limiter).allowed


def test_an_idle_key_refills_completely_and_no_further() -> None:
    rate_limiter, stopwatch = limiter()
    for _ in range(3):
        acquire(rate_limiter)
    stopwatch.advance(3600)
    decisions = [acquire(rate_limiter) for _ in range(4)]
    assert [d.allowed for d in decisions] == [True, True, True, False]


def test_reset_after_is_the_time_until_the_quota_is_full_again() -> None:
    rate_limiter, _ = limiter()
    acquire(rate_limiter)
    assert acquire(rate_limiter).reset_after_ns == 2 * SECOND


def test_keys_have_their_own_quota() -> None:
    rate_limiter, _ = limiter()
    for _ in range(3):
        acquire(rate_limiter, "a")
    assert not acquire(rate_limiter, "a").allowed
    assert acquire(rate_limiter, "b").remaining == 2


def test_past_the_key_limit_the_least_recently_used_key_is_forgotten() -> None:
    rate_limiter, _ = limiter(max_keys=2)
    for _ in range(3):
        acquire(rate_limiter, "a")
        acquire(rate_limiter, "b")
    acquire(rate_limiter, "c")
    assert acquire(rate_limiter, "a").remaining == 2


@pytest.mark.parametrize("per_minute", INEXACT_RATES)
def test_an_interval_is_whole_microseconds_and_never_slower_than_the_rate(per_minute: int) -> None:
    interval_ns = Quota(per_minute, burst=1).interval_ns
    assert interval_ns % 1000 == 0
    assert 0 <= 60 * SECOND - interval_ns * per_minute < 1000 * per_minute + per_minute
