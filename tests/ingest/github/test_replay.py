import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from tandemetry.ingest.github.ports import DeliveryLedgerUnavailableError
from tandemetry.ingest.github.replay import Claim, ReplayGuard, body_digest
from tests.fakes import AdvancingClock, FakeDeliveryLedger, FakeMetrics

NOW = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
WINDOW = timedelta(hours=24)
BODY = b'{"zen": "Keep it logically awesome."}'
TIMEOUT_S = 0.05


class HangingLedger(FakeDeliveryLedger):
    async def claim(self, digest: bytes, at: datetime, seen_after: datetime) -> bool:
        await asyncio.Event().wait()
        return True

    async def release(self, digest: bytes) -> None:
        await asyncio.Event().wait()


class StopAfter:
    def __init__(self, rounds: int) -> None:
        self.waits: list[float] = []
        self._rounds = rounds

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
        if len(self.waits) == self._rounds:
            raise asyncio.CancelledError


def guard(
    ledger: FakeDeliveryLedger, clock: AdvancingClock, metrics: FakeMetrics | None = None
) -> ReplayGuard:
    return ReplayGuard(ledger, metrics or FakeMetrics(), clock, WINDOW, TIMEOUT_S)


def test_a_body_is_a_replay_within_the_window_and_first_again_after_it() -> None:
    ledger, clock = FakeDeliveryLedger(), AdvancingClock(NOW)
    replays = guard(ledger, clock)
    claims = [asyncio.run(replays.claim(BODY))]
    clock.now += WINDOW - timedelta(seconds=1)
    claims.append(asyncio.run(replays.claim(BODY)))
    clock.now += timedelta(seconds=1)
    claims.append(asyncio.run(replays.claim(BODY)))
    assert claims == [Claim.FIRST, Claim.REPLAY, Claim.FIRST]
    assert ledger.received == {body_digest(BODY): NOW + WINDOW}


def test_a_released_body_is_first_again() -> None:
    replays = guard(FakeDeliveryLedger(), AdvancingClock(NOW))
    asyncio.run(replays.claim(BODY))
    asyncio.run(replays.release(BODY))
    assert asyncio.run(replays.claim(BODY)) is Claim.FIRST


def test_an_unavailable_ledger_leaves_bodies_unchecked_and_counts_each_failure() -> None:
    metrics = FakeMetrics()
    ledger = FakeDeliveryLedger(DeliveryLedgerUnavailableError("down"))
    replays = guard(ledger, AdvancingClock(NOW), metrics)
    assert asyncio.run(replays.claim(BODY)) is Claim.UNCHECKED
    asyncio.run(replays.release(BODY))
    assert metrics.webhook_ledger_failures == 2


def test_purging_forgets_bodies_older_than_the_window_every_interval() -> None:
    ledger, clock = FakeDeliveryLedger(), AdvancingClock(NOW)
    ledger.received = {b"old": NOW - WINDOW, b"new": NOW - WINDOW + timedelta(seconds=1)}
    sleep = StopAfter(rounds=2)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(guard(ledger, clock).purge_forever(60.0, sleep))
    assert ledger.purged_before == [NOW - WINDOW, NOW - WINDOW]
    assert sleep.waits == [60.0, 60.0]
    assert list(ledger.received) == [b"new"]


def test_purging_goes_on_after_a_failure() -> None:
    metrics = FakeMetrics()
    ledger = FakeDeliveryLedger(DeliveryLedgerUnavailableError("down"))
    sleep = StopAfter(rounds=3)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(guard(ledger, AdvancingClock(NOW), metrics).purge_forever(60.0, sleep))
    assert metrics.webhook_ledger_failures == 3


def test_a_ledger_that_does_not_answer_in_time_leaves_bodies_unchecked() -> None:
    metrics = FakeMetrics()
    replays = guard(HangingLedger(), AdvancingClock(NOW), metrics)
    assert asyncio.run(replays.claim(BODY)) is Claim.UNCHECKED
    asyncio.run(replays.release(BODY))
    assert metrics.webhook_ledger_failures == 2
