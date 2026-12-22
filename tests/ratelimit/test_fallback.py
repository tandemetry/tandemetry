import asyncio
import logging

import pytest

from tandemetry.ratelimit.fallback import FallbackRateLimiter, StoreOutage
from tandemetry.ratelimit.gcra import (
    NANOS_PER_SECOND,
    Decision,
    InMemoryRateLimiter,
    Quota,
    RateLimiterUnavailableError,
)
from tests.fakes import FakeMetrics, ManualNanoStopwatch

QUOTA = Quota(per_minute=60, burst=2)
RETRY_S = 5


class FlakyStore:
    def __init__(self, stopwatch: ManualNanoStopwatch) -> None:
        self._limiter = InMemoryRateLimiter(QUOTA, 100, stopwatch)
        self.down = False
        self.calls = 0
        self.slow = asyncio.Event()

    @property
    def quota(self) -> Quota:
        return QUOTA

    async def acquire(self, key: str) -> Decision:
        self.calls += 1
        await (self.slow.wait() if key == "slow" else asyncio.sleep(0))
        if self.down:
            raise RateLimiterUnavailableError("ConnectionError")
        return await self._limiter.acquire(key)


class Setup:
    def __init__(self, local: bool = True) -> None:
        self.stopwatch = ManualNanoStopwatch()
        self.store = FlakyStore(self.stopwatch)
        self.metrics = FakeMetrics()
        self.outage = StoreOutage(RETRY_S * NANOS_PER_SECOND, self.stopwatch)
        self.limiter = self.tier(local)

    def tier(self, local: bool = True) -> FallbackRateLimiter:
        return FallbackRateLimiter(
            self.store,
            InMemoryRateLimiter(QUOTA, 100, self.stopwatch) if local else None,
            self.outage,
            self.metrics.rate_limit_store_failed,
        )

    def allowed(self, count: int = 1) -> list[bool]:
        return [asyncio.run(self.limiter.acquire("k")).allowed for _ in range(count)]


def test_the_shared_store_decides_while_it_answers() -> None:
    setup = Setup()
    assert setup.allowed(3) == [True, True, False]
    assert (setup.store.calls, setup.metrics.rate_limit_store_failures) == (3, 0)


def test_without_the_store_this_process_still_limits_and_counts_each_request() -> None:
    setup = Setup()
    setup.store.down = True
    assert setup.allowed(3) == [True, True, False]
    assert setup.metrics.rate_limit_store_failures == 3


def test_an_outage_is_retried_once_per_interval_by_all_tiers_together() -> None:
    setup = Setup()
    other = setup.tier()
    setup.store.down = True
    setup.allowed(2)
    asyncio.run(other.acquire("k"))
    assert setup.store.calls == 1
    setup.stopwatch.advance(RETRY_S)

    async def at_once() -> None:
        await asyncio.gather(*(tier.acquire("k") for tier in (setup.limiter, other) * 5))

    asyncio.run(at_once())
    assert setup.store.calls == 2


def test_the_store_decides_again_after_it_recovers(caplog: pytest.LogCaptureFixture) -> None:
    setup = Setup()
    setup.store.down = True
    with caplog.at_level(logging.INFO):
        for _ in range(3):
            setup.allowed()
            setup.stopwatch.advance(RETRY_S)
        setup.store.down = False
        setup.allowed(2)
    assert setup.store.calls == 5
    assert setup.metrics.rate_limit_store_failures == 3
    assert [record.getMessage() for record in caplog.records] == [
        "rate limit store unavailable: ConnectionError",
        "rate limit store answers again",
    ]


def test_a_late_answer_does_not_end_an_outage_that_began_after_it_was_asked() -> None:
    setup = Setup()

    async def overlap() -> None:
        late = asyncio.create_task(setup.limiter.acquire("slow"))
        await asyncio.sleep(0)
        setup.store.down = True
        await setup.limiter.acquire("k")
        setup.store.down = False
        setup.store.slow.set()
        await late
        await setup.limiter.acquire("k")

    asyncio.run(overlap())
    assert setup.store.calls == 2
    setup.stopwatch.advance(RETRY_S)
    setup.allowed(2)
    assert setup.store.calls == 4


def test_closed_refuses_to_decide_without_the_store() -> None:
    setup = Setup(local=False)
    assert setup.allowed() == [True]
    setup.store.down = True
    for _ in range(2):
        with pytest.raises(RateLimiterUnavailableError) as refusal:
            setup.allowed()
        assert refusal.value.retry_after_ns == RETRY_S * NANOS_PER_SECOND
    assert setup.metrics.rate_limit_store_failures == 2
