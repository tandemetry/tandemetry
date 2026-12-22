from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    ProcessCollector,
    start_http_server,
)

from tandemetry.settings import ObservabilitySettings

BATCH_RECORD_BUCKETS = (1, 5, 10, 50, 100, 250, 500, 1000)
BATCH_DURATION_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600)
HTTP_DURATION_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30)
RATE_LIMIT_WAIT_BUCKETS = (1, 5, 15, 60, 300, 900, 3600)
ACCEPTED = "accepted"
REJECTED = "rejected"
PUBLISHED = "ok"
PUBLISH_FAILED = "failed"
NO_RESPONSE = "error"


class PrometheusMetrics:
    """The process's Prometheus instruments, registered on its own registry."""

    def __init__(self, registry: CollectorRegistry) -> None:
        ProcessCollector(registry=registry)
        self._batch_records = Histogram(
            "tandemetry_consumer_batch_records",
            "Records per processed batch.",
            buckets=BATCH_RECORD_BUCKETS,
            registry=registry,
        )
        self._batch_seconds = Histogram(
            "tandemetry_consumer_batch_duration_seconds",
            "Time from receiving a batch to committing it.",
            buckets=BATCH_DURATION_BUCKETS,
            registry=registry,
        )
        self._records = Counter(
            "tandemetry_consumer_records",
            "Records processed, by outcome.",
            ["outcome"],
            registry=registry,
        )
        self._accepted = self._records.labels(outcome=ACCEPTED)
        self._rejected = self._records.labels(outcome=REJECTED)
        self._lag = Gauge(
            "tandemetry_consumer_lag_records",
            "Records of an assigned partition not yet fetched, measured after each poll.",
            ["topic", "partition"],
            registry=registry,
        )
        self._http_requests = Counter(
            "tandemetry_http_requests",
            "HTTP requests answered, by method, route template and status.",
            ["method", "route", "status"],
            registry=registry,
        )
        self._http_seconds = Histogram(
            "tandemetry_http_request_duration_seconds",
            "Time to answer an HTTP request, by method and route template.",
            ["method", "route"],
            buckets=HTTP_DURATION_BUCKETS,
            registry=registry,
        )
        self._http_auth_failures = Counter(
            "tandemetry_http_auth_failures",
            "Requests refused with 401 or 403 for their credentials, by route template.",
            ["route"],
            registry=registry,
        )
        self._http_rate_limited = Counter(
            "tandemetry_http_rate_limited",
            "Requests refused with 429, by route template and rate-limit tier.",
            ["route", "tier"],
            registry=registry,
        )
        self._rate_limit_store_failures = Counter(
            "tandemetry_rate_limit_store_failures",
            "Rate-limit decisions the shared store did not make during its failures.",
            registry=registry,
        )
        self._github_requests = Counter(
            "tandemetry_github_requests",
            "GitHub API requests, by response status; error when no response arrived.",
            ["status"],
            registry=registry,
        )
        self._github_rate_limit_waits = Histogram(
            "tandemetry_github_rate_limit_wait_seconds",
            "Waits for a GitHub rate limit reset.",
            buckets=RATE_LIMIT_WAIT_BUCKETS,
            registry=registry,
        )
        self._webhook_replays = Counter(
            "tandemetry_webhook_replays",
            "Signed webhook deliveries not published: the same body arrived within the window.",
            registry=registry,
        )
        self._webhook_ledger_failures = Counter(
            "tandemetry_webhook_ledger_failures",
            "Failed reads or writes of the delivery ledger; deliveries were published unchecked.",
            registry=registry,
        )
        self._published = Counter(
            "tandemetry_kafka_published_messages",
            "Messages handed to Kafka, by topic and outcome.",
            ["topic", "outcome"],
            registry=registry,
        )

    def batch_done(self, records: int, rejected: int, seconds: float) -> None:
        self._batch_records.observe(records)
        self._batch_seconds.observe(seconds)
        self._accepted.inc(records - rejected)
        self._rejected.inc(rejected)

    def partition_lag(self, topic: str, partition: int, records: int) -> None:
        self._lag.labels(topic=topic, partition=str(partition)).set(records)

    def partition_unassigned(self, topic: str, partition: int) -> None:
        self._lag.remove(topic, str(partition))

    def http_request_done(self, method: str, route: str, status: int, seconds: float) -> None:
        self._http_requests.labels(method=method, route=route, status=str(status)).inc()
        self._http_seconds.labels(method=method, route=route).observe(seconds)

    def http_auth_failed(self, route: str) -> None:
        self._http_auth_failures.labels(route=route).inc()

    def http_rate_limited(self, route: str, tier: str) -> None:
        self._http_rate_limited.labels(route=route, tier=tier).inc()

    def rate_limit_store_failed(self) -> None:
        self._rate_limit_store_failures.inc()

    def github_request_done(self, status: int | None) -> None:
        self._github_requests.labels(status=NO_RESPONSE if status is None else str(status)).inc()

    def github_rate_limit_waited(self, seconds: float) -> None:
        self._github_rate_limit_waits.observe(seconds)

    def webhook_replayed(self) -> None:
        self._webhook_replays.inc()

    def webhook_ledger_failed(self) -> None:
        self._webhook_ledger_failures.inc()

    def published(self, topic: str) -> None:
        self._published.labels(topic=topic, outcome=PUBLISHED).inc()

    def publish_failed(self, topic: str) -> None:
        self._published.labels(topic=topic, outcome=PUBLISH_FAILED).inc()


@contextmanager
def metrics_listener(
    settings: ObservabilitySettings, registry: CollectorRegistry
) -> Iterator[str | None]:
    """Serve `registry` at `/metrics` for the block; the URL, or None when no port is configured."""
    if settings.metrics_port is None:
        yield None
        return
    server, thread = start_http_server(
        settings.metrics_port, addr=settings.metrics_host, registry=registry
    )
    try:
        yield f"http://{settings.metrics_host}:{server.server_port}/metrics"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
