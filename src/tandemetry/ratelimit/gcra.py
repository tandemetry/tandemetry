from collections import OrderedDict
from dataclasses import dataclass
from time import monotonic_ns
from typing import Protocol

from tandemetry.clock import NanoStopwatch

NANOS_PER_MICRO = 1_000
NANOS_PER_SECOND = 1_000_000_000
NANOS_PER_MINUTE = 60 * NANOS_PER_SECOND


@dataclass(frozen=True)
class Quota:
    """A sustained rate with a burst: `burst` requests at once, refilled at `per_minute`."""

    per_minute: int
    burst: int

    def __post_init__(self) -> None:
        if self.per_minute < 1 or self.burst < 1:
            raise ValueError("a quota needs at least one request per minute and a burst of one")

    @property
    def interval_ns(self) -> int:
        """Nanoseconds between two requests at the sustained rate, in whole microseconds."""
        return NANOS_PER_MINUTE // self.per_minute // NANOS_PER_MICRO * NANOS_PER_MICRO

    @property
    def window_ns(self) -> int:
        """Nanoseconds an empty quota takes to refill completely."""
        return self.interval_ns * self.burst


@dataclass(frozen=True)
class Decision:
    """Whether one request may pass, and the state of its key's quota afterwards."""

    allowed: bool
    remaining: int
    reset_after_ns: int
    retry_after_ns: int


class RateLimiterUnavailableError(Exception):
    """The store that holds the quotas could not decide; `retry_after_ns` says when to ask again."""

    def __init__(self, message: str, retry_after_ns: int = NANOS_PER_SECOND) -> None:
        super().__init__(message)
        self.retry_after_ns = retry_after_ns


class RateLimiter(Protocol):
    @property
    def quota(self) -> Quota:
        """The quota every key gets."""

    async def acquire(self, key: str) -> Decision:
        """Spend one request of `key`'s quota, or refuse without spending."""


class InMemoryRateLimiter:
    """GCRA in whole nanoseconds over one process's memory, least recently used keys evicted."""

    def __init__(
        self, quota: Quota, max_keys: int, stopwatch: NanoStopwatch = monotonic_ns
    ) -> None:
        self._quota = quota
        self._max_keys = max_keys
        self._stopwatch = stopwatch
        self._arrivals: OrderedDict[str, int] = OrderedDict()

    @property
    def quota(self) -> Quota:
        return self._quota

    async def acquire(self, key: str) -> Decision:
        now = self._stopwatch()
        arrival = max(self._arrivals.get(key, now), now)
        next_arrival = arrival + self._quota.interval_ns
        allowed_from = next_arrival - self._quota.window_ns
        if now < allowed_from:
            return Decision(
                allowed=False,
                remaining=0,
                reset_after_ns=arrival - now,
                retry_after_ns=allowed_from - now,
            )
        self._arrivals[key] = next_arrival
        self._arrivals.move_to_end(key)
        self._evict(now)
        return Decision(
            allowed=True,
            remaining=(now - allowed_from) // self._quota.interval_ns,
            reset_after_ns=next_arrival - now,
            retry_after_ns=0,
        )

    def _evict(self, now: int) -> None:
        while self._arrivals:
            key, arrival = next(iter(self._arrivals.items()))
            if arrival > now and len(self._arrivals) <= self._max_keys:
                return
            del self._arrivals[key]
