from datetime import datetime, timedelta

from tandemetry.api.observability import AnsweredRequest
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


class FakeMetrics:
    def __init__(self) -> None:
        self.batches: list[tuple[int, int, float]] = []
        self.lags: dict[tuple[str, int], int] = {}
        self.http_requests: list[tuple[str, str, int]] = []
        self.http_seconds: list[float] = []
        self.auth_failures: list[str] = []
        self.rate_limited: list[tuple[str, str]] = []
        self.github_statuses: list[int | None] = []
        self.rate_limit_waits: list[float] = []
        self.published_to: list[str] = []
        self.failed_to: list[str] = []

    def batch_done(self, records: int, rejected: int, seconds: float) -> None:
        self.batches.append((records, rejected, seconds))

    def partition_lag(self, topic: str, partition: int, records: int) -> None:
        self.lags[(topic, partition)] = records

    def partition_unassigned(self, topic: str, partition: int) -> None:
        del self.lags[(topic, partition)]

    def http_request_done(self, method: str, route: str, status: int, seconds: float) -> None:
        self.http_requests.append((method, route, status))
        self.http_seconds.append(seconds)

    def http_auth_failed(self, route: str) -> None:
        self.auth_failures.append(route)

    def http_rate_limited(self, route: str, tier: str) -> None:
        self.rate_limited.append((route, tier))

    def github_request_done(self, status: int | None) -> None:
        self.github_statuses.append(status)

    def github_rate_limit_waited(self, seconds: float) -> None:
        self.rate_limit_waits.append(seconds)

    def published(self, topic: str) -> None:
        self.published_to.append(topic)

    def publish_failed(self, topic: str) -> None:
        self.failed_to.append(topic)


class TickingStopwatch:
    def __init__(self, tick: float) -> None:
        self._tick = tick
        self._now = 0.0

    def __call__(self) -> float:
        self._now += self._tick
        return self._now


class FakeAuditLog:
    def __init__(self) -> None:
        self.requests: list[AnsweredRequest] = []

    def request_answered(self, request: AnsweredRequest) -> None:
        self.requests.append(request)


class ManualNanoStopwatch:
    def __init__(self) -> None:
        self.now = 1_000_000 * 1_000_000_000

    def __call__(self) -> int:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += round(seconds * 1_000_000_000)

    def advance_ns(self, nanoseconds: int) -> None:
        self.now += nanoseconds
