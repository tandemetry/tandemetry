import socket
import sys

import httpx
import pytest
from prometheus_client import CollectorRegistry

from tandemetry.observability.prometheus import PrometheusMetrics, metrics_listener
from tandemetry.settings import ObservabilitySettings

LOCALHOST = "127.0.0.1"


def sample(registry: CollectorRegistry, name: str, **labels: str) -> float | None:
    return registry.get_sample_value(name, labels)


def test_a_batch_updates_size_duration_and_outcomes() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry).batch_done(records=10, rejected=3, seconds=0.4)
    assert sample(registry, "tandemetry_consumer_batch_records_count") == 1
    assert sample(registry, "tandemetry_consumer_batch_records_sum") == 10
    assert sample(registry, "tandemetry_consumer_batch_duration_seconds_sum") == 0.4
    assert sample(registry, "tandemetry_consumer_records_total", outcome="accepted") == 7
    assert sample(registry, "tandemetry_consumer_records_total", outcome="rejected") == 3


def test_outcomes_exist_before_the_first_batch() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    assert sample(registry, "tandemetry_consumer_records_total", outcome="rejected") == 0


def test_registries_do_not_share_instruments() -> None:
    first, second = CollectorRegistry(), CollectorRegistry()
    PrometheusMetrics(first).batch_done(records=1, rejected=0, seconds=0.1)
    PrometheusMetrics(second)
    assert sample(second, "tandemetry_consumer_batch_records_count") == 0


def test_lag_is_set_per_partition_and_dropped_when_unassigned() -> None:
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)
    metrics.partition_lag("events.normalized", 0, 20)
    metrics.partition_lag("events.normalized", 1, 3)
    metrics.partition_unassigned("events.normalized", 1)
    name = "tandemetry_consumer_lag_records"
    assert sample(registry, name, topic="events.normalized", partition="0") == 20
    assert sample(registry, name, topic="events.normalized", partition="1") is None


def test_http_requests_are_counted_and_timed_by_route() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry).http_request_done("GET", "/healthz", 200, 0.02)
    assert (
        sample(
            registry, "tandemetry_http_requests_total", method="GET", route="/healthz", status="200"
        )
        == 1
    )
    assert (
        sample(
            registry, "tandemetry_http_request_duration_seconds_sum", method="GET", route="/healthz"
        )
        == 0.02
    )


def test_github_requests_are_counted_by_status_or_error() -> None:
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)
    metrics.github_request_done(200)
    metrics.github_request_done(None)
    assert sample(registry, "tandemetry_github_requests_total", status="200") == 1
    assert sample(registry, "tandemetry_github_requests_total", status="error") == 1


def test_rate_limit_waits_are_observed() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry).github_rate_limit_waited(90.0)
    assert sample(registry, "tandemetry_github_rate_limit_wait_seconds_count") == 1
    assert sample(registry, "tandemetry_github_rate_limit_wait_seconds_sum") == 90.0


def test_publishes_are_counted_by_topic_and_outcome() -> None:
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)
    metrics.published("raw.github")
    metrics.publish_failed("raw.github")
    name = "tandemetry_kafka_published_messages_total"
    assert sample(registry, name, topic="raw.github", outcome="ok") == 1
    assert sample(registry, name, topic="raw.github", outcome="failed") == 1


@pytest.mark.skipif(sys.platform != "linux", reason="process metrics read /proc")
def test_process_metrics_are_registered() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    assert sample(registry, "process_resident_memory_bytes") is not None


def test_listener_serves_the_registry_and_stops_with_the_block(unused_tcp_port: int) -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry)
    settings = ObservabilitySettings(metrics_port=unused_tcp_port)
    with metrics_listener(settings, registry) as url:
        assert url == f"http://{LOCALHOST}:{unused_tcp_port}/metrics"
        assert "tandemetry_consumer_records_total" in httpx.get(url).text
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection((LOCALHOST, unused_tcp_port), timeout=1).close()


def test_listener_is_off_without_a_port() -> None:
    with metrics_listener(ObservabilitySettings(), CollectorRegistry()) as url:
        assert url is None


def test_auth_failures_are_counted_by_route() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry).http_auth_failed("/webhooks/github")
    assert sample(registry, "tandemetry_http_auth_failures_total", route="/webhooks/github") == 1


def test_rate_limited_requests_are_counted_by_route_and_tier() -> None:
    registry = CollectorRegistry()
    PrometheusMetrics(registry).http_rate_limited("/api/v1/metrics/cohorts", "client")
    assert (
        sample(
            registry,
            "tandemetry_http_rate_limited_total",
            route="/api/v1/metrics/cohorts",
            tier="client",
        )
        == 1
    )


def test_webhook_replays_and_ledger_failures_are_counted() -> None:
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)
    metrics.webhook_replayed()
    metrics.webhook_ledger_failed()
    metrics.webhook_ledger_failed()
    assert sample(registry, "tandemetry_webhook_replays_total") == 1
    assert sample(registry, "tandemetry_webhook_ledger_failures_total") == 2


def test_decisions_without_the_shared_store_count_from_zero() -> None:
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)
    assert sample(registry, "tandemetry_rate_limit_store_failures_total") == 0
    metrics.rate_limit_store_failed()
    assert sample(registry, "tandemetry_rate_limit_store_failures_total") == 1
