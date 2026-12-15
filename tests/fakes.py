from datetime import datetime, timedelta

from tandemetry.events.envelope import Event
from tandemetry.ingest.github.raw import RawWebhook


class FakeEventPublisher:
    def __init__(self) -> None:
        self.published: list[Event] = []

    async def publish(self, event: Event) -> None:
        self.published.append(event)


class FakeRawPublisher:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.published: list[RawWebhook] = []

    async def publish(self, webhook: RawWebhook) -> None:
        if self._error is not None:
            raise self._error
        self.published.append(webhook)


class Sleeps:
    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


class AdvancingClock:
    def __init__(self, now: datetime) -> None:
        self.now = now
        self.waits: list[float] = []

    def __call__(self) -> datetime:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += timedelta(seconds=seconds)


class FakeBatchMetrics:
    def __init__(self) -> None:
        self.batches: list[tuple[int, int, float]] = []

    def batch_done(self, records: int, rejected: int, seconds: float) -> None:
        self.batches.append((records, rejected, seconds))


class TickingStopwatch:
    def __init__(self, tick: float) -> None:
        self._tick = tick
        self._now = 0.0

    def __call__(self) -> float:
        self._now += self._tick
        return self._now
