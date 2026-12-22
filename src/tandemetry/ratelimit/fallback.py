import logging
from collections.abc import Callable
from time import monotonic_ns

from tandemetry.clock import NanoStopwatch
from tandemetry.ratelimit.gcra import (
    Decision,
    Quota,
    RateLimiter,
    RateLimiterUnavailableError,
)

logger = logging.getLogger(__name__)


class StoreOutage:
    """Remembers that the shared store failed, and lets one request at a time try it again."""

    def __init__(self, retry_interval_ns: int, stopwatch: NanoStopwatch = monotonic_ns) -> None:
        self._retry_interval_ns = retry_interval_ns
        self._stopwatch = stopwatch
        self._retry_at: int | None = None
        self._failures = 0

    def admit(self) -> int | None:
        """A ticket to try the store, or None; during an outage, one ticket per retry interval."""
        if self._retry_at is None:
            return self._failures
        now = self._stopwatch()
        if now < self._retry_at:
            return None
        self._retry_at = now + self._retry_interval_ns
        return self._failures

    def retry_after_ns(self) -> int:
        """Nanoseconds until the store is tried again."""
        return 0 if self._retry_at is None else max(0, self._retry_at - self._stopwatch())

    def failed(self, error: Exception) -> None:
        """Start an outage, or prolong the current one."""
        if self._retry_at is None:
            logger.warning("rate limit store unavailable: %s", error)
        self._retry_at = self._stopwatch() + self._retry_interval_ns
        self._failures += 1

    def answered(self, ticket: int) -> None:
        """End the outage, unless the store failed after this ticket was given."""
        if self._retry_at is not None and ticket == self._failures:
            logger.warning("rate limit store answers again")
            self._retry_at = None


class FallbackRateLimiter:
    """Limits in the shared store; without it, in this process or not at all but by refusing."""

    def __init__(
        self,
        shared: RateLimiter,
        local: RateLimiter | None,
        outage: StoreOutage,
        store_failed: Callable[[], None],
    ) -> None:
        self._shared = shared
        self._local = local
        self._outage = outage
        self._store_failed = store_failed

    @property
    def quota(self) -> Quota:
        return self._shared.quota

    async def acquire(self, key: str) -> Decision:
        ticket = self._outage.admit()
        if ticket is not None:
            try:
                decision = await self._shared.acquire(key)
            except RateLimiterUnavailableError as error:
                self._outage.failed(error)
            else:
                self._outage.answered(ticket)
                return decision
        self._store_failed()
        if self._local is None:
            raise RateLimiterUnavailableError(
                "the shared rate limit store is unavailable", self._outage.retry_after_ns()
            )
        return await self._local.acquire(key)
