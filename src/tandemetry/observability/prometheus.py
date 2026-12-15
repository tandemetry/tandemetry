from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Histogram,
    ProcessCollector,
    start_http_server,
)

from tandemetry.settings import ObservabilitySettings

BATCH_RECORD_BUCKETS = (1, 5, 10, 50, 100, 250, 500, 1000)
BATCH_DURATION_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600)
ACCEPTED = "accepted"
REJECTED = "rejected"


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

    def batch_done(self, records: int, rejected: int, seconds: float) -> None:
        self._batch_records.observe(records)
        self._batch_seconds.observe(seconds)
        self._accepted.inc(records - rejected)
        self._rejected.inc(rejected)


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
