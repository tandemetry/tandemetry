import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from enum import StrEnum
from typing import Protocol

from tandemetry.clock import Clock
from tandemetry.ingest.github.ports import DeliveryLedger, DeliveryLedgerUnavailableError

logger = logging.getLogger(__name__)

Sleep = Callable[[float], Awaitable[None]]


class Claim(StrEnum):
    FIRST = "first"
    REPLAY = "replay"
    UNCHECKED = "unchecked"


class ReplayMetrics(Protocol):
    def webhook_replayed(self) -> None:
        """Count one signed delivery refused as a replay."""

    def webhook_ledger_failed(self) -> None:
        """Count one failed read or write of the delivery ledger."""


def body_digest(body: bytes) -> bytes:
    """The SHA-256 of a delivery body, the part GitHub's signature covers."""
    return hashlib.sha256(body).digest()


class ReplayGuard:
    """Tells the first receipt of a signed body from a replay within the window; fails open."""

    def __init__(
        self,
        ledger: DeliveryLedger,
        metrics: ReplayMetrics,
        clock: Clock,
        window: timedelta,
        timeout_s: float,
    ) -> None:
        self._ledger = ledger
        self._metrics = metrics
        self._clock = clock
        self._window = window
        self._timeout_s = timeout_s

    async def claim(self, body: bytes) -> Claim:
        """Whether `body` arrives for the first time in the window; `UNCHECKED` without a ledger."""
        now = self._clock()
        try:
            async with asyncio.timeout(self._timeout_s):
                first = await self._ledger.claim(body_digest(body), now, now - self._window)
        except (DeliveryLedgerUnavailableError, TimeoutError) as error:
            self._ledger_failed("claim", error)
            return Claim.UNCHECKED
        if not first:
            self._metrics.webhook_replayed()
            return Claim.REPLAY
        return Claim.FIRST

    async def release(self, body: bytes) -> None:
        """Undo the claim of `body`, so a retry after a failed publish is not a replay."""
        try:
            async with asyncio.timeout(self._timeout_s):
                await self._ledger.release(body_digest(body))
        except (DeliveryLedgerUnavailableError, TimeoutError) as error:
            self._ledger_failed("release", error)

    async def purge_forever(self, interval_s: float, sleep: Sleep) -> None:
        """Forget deliveries older than the window now and every `interval_s` until cancelled."""
        while True:
            try:
                await self._ledger.purge(self._clock() - self._window)
            except DeliveryLedgerUnavailableError as error:
                self._ledger_failed("purge", error)
            await sleep(interval_s)

    def _ledger_failed(self, action: str, error: Exception) -> None:
        self._metrics.webhook_ledger_failed()
        logger.warning("delivery ledger %s failed", action, exc_info=error)
