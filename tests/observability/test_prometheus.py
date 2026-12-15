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
