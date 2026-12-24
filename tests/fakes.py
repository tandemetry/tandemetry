from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta

from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import NoOpTracer, Tracer
from pydantic import SecretStr

from tandemetry.api.observability import AnsweredRequest
from tandemetry.auth.api_keys import (
    KEY_CREATED,
    ApiKey,
    Authorship,
    KeyAction,
    KeyChange,
    Revocation,
    StoredKey,
)
from tandemetry.clock import Clock, utc_now
from tandemetry.events.dead_letters import DeadLetter, RecordHeaders
from tandemetry.events.envelope import Event
from tandemetry.ingest.github.ports import DeliveryLedger, RawWebhookPublisher
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.receiver import WebhookReceiver
from tandemetry.ingest.github.replay import ReplayGuard, ReplayMetrics
from tandemetry.ingest.github.signature import WebhookSignature

REPLAY_WINDOW = timedelta(hours=24)
REPLAY_TIMEOUT_S = 2.0


class FakeEventPublisher:
    def __init__(self) -> None:
        self.published: list[Event] = []

    async def publish(self, event: Event) -> None:
        self.published.append(event)


class FakeDeadLetters:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.letters: list[DeadLetter] = []

    async def put(self, letter: DeadLetter) -> None:
        if self._error is not None:
            raise self._error
        self.letters.append(letter)


class FakeRawPublisher:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.published: list[RawWebhook] = []

    async def publish(self, webhook: RawWebhook) -> None:
        if self._error is not None:
            raise self._error
        self.published.append(webhook)


class FakeSender:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.sent: list[tuple[str, bytes, bytes | None, RecordHeaders]] = []

    async def send_and_wait(
        self, topic: str, value: bytes, key: bytes | None, headers: RecordHeaders
    ) -> object:
        if self._error is not None:
            raise self._error
        self.sent.append((topic, value, key, headers))
        return None


def trace_id_sent(headers: RecordHeaders) -> bytes:
    [traceparent] = [value for name, value in headers if name == "traceparent"]
    assert traceparent is not None
    return traceparent.split(b"-")[1]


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
        self.webhook_replays = 0
        self.webhook_ledger_failures = 0
        self.rate_limited: list[tuple[str, str]] = []
        self.rate_limit_store_failures = 0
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

    def webhook_replayed(self) -> None:
        self.webhook_replays += 1

    def webhook_ledger_failed(self) -> None:
        self.webhook_ledger_failures += 1

    def http_rate_limited(self, route: str, tier: str) -> None:
        self.rate_limited.append((route, tier))

    def rate_limit_store_failed(self) -> None:
        self.rate_limit_store_failures += 1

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


class RecordedSpans:
    def __init__(self) -> None:
        self._exporter = InMemorySpanExporter()
        provider = TracerProvider(shutdown_on_exit=False)
        provider.add_span_processor(SimpleSpanProcessor(self._exporter))
        self.tracer = provider.get_tracer("tests")

    def named(self, name: str) -> list[ReadableSpan]:
        return [span for span in self._exporter.get_finished_spans() if span.name == name]

    def one(self, name: str) -> ReadableSpan:
        [span] = self.named(name)
        return span


@asynccontextmanager
async def open_no_op_tracer() -> AsyncIterator[Tracer]:
    yield NoOpTracer()


class FakeApiKeyStore:
    def __init__(self) -> None:
        self.keys: dict[str, ApiKey] = {}
        self.digests: dict[str, bytes] = {}
        self.use_writes: list[datetime] = []
        self.changes: list[KeyChange] = []

    async def add(self, key: ApiKey, digest: bytes, authorship: Authorship) -> None:
        self.keys[key.id] = key
        self.digests[key.id] = digest
        self._record(KeyAction.CREATE, KEY_CREATED, key.id, key.created_at, authorship)

    async def all(self) -> Sequence[ApiKey]:
        return sorted(self.keys.values(), key=lambda key: (key.created_at, key.id))

    async def revoke(self, key_id: str, at: datetime, authorship: Authorship) -> Revocation:
        outcome = self._revoked(key_id, at)
        self._record(KeyAction.REVOKE, outcome, key_id, at, authorship)
        return outcome

    async def history(self) -> Sequence[KeyChange]:
        return self.changes

    def _record(
        self, action: KeyAction, outcome: str, key_id: str, at: datetime, authorship: Authorship
    ) -> None:
        key = self.keys.get(key_id)
        self.changes.append(
            KeyChange(
                at,
                action,
                outcome,
                key_id,
                None if key is None else key.name,
                frozenset() if key is None else key.scopes,
                None if key is None else key.expires_at,
                authorship,
                "tandemetry_serve",
            )
        )

    def _revoked(self, key_id: str, at: datetime) -> Revocation:
        key = self.keys.get(key_id)
        if key is None:
            return Revocation.UNKNOWN
        if key.revoked_at is not None:
            return Revocation.ALREADY_REVOKED
        self.keys[key_id] = replace(key, revoked_at=at)
        return Revocation.REVOKED

    async def find(self, key_id: str) -> StoredKey | None:
        key = self.keys.get(key_id)
        return None if key is None else StoredKey(key, self.digests[key_id])

    async def record_use(self, key_id: str, at: datetime, interval: timedelta) -> None:
        self.use_writes.append(at)
        key = self.keys[key_id]
        if key.last_used_at is None or key.last_used_at <= at - interval:
            self.keys[key_id] = replace(key, last_used_at=at)


class FakeDeliveryLedger:
    def __init__(self, error: Exception | None = None) -> None:
        self.received: dict[bytes, datetime] = {}
        self.purged_before: list[datetime] = []
        self._error = error

    async def claim(self, digest: bytes, at: datetime, seen_after: datetime) -> bool:
        self._fail()
        previous = self.received.get(digest)
        if previous is not None and previous > seen_after:
            return False
        self.received[digest] = at
        return True

    async def release(self, digest: bytes) -> None:
        self._fail()
        self.received.pop(digest, None)

    async def purge(self, before: datetime) -> None:
        self._fail()
        self.purged_before.append(before)
        self.received = {key: at for key, at in self.received.items() if at > before}

    def _fail(self) -> None:
        if self._error is not None:
            raise self._error


def webhook_receiver(
    key: str,
    publisher: RawWebhookPublisher,
    ledger: DeliveryLedger | None = None,
    metrics: ReplayMetrics | None = None,
    clock: Clock = utc_now,
) -> WebhookReceiver:
    replays = ReplayGuard(
        ledger or FakeDeliveryLedger(),
        metrics or FakeMetrics(),
        clock,
        REPLAY_WINDOW,
        REPLAY_TIMEOUT_S,
    )
    return WebhookReceiver(WebhookSignature(SecretStr(key)), publisher, replays)
