import argparse
import asyncio

import httpx
import pytest
from opentelemetry.trace import NoOpTracer

from tandemetry.cli import commands
from tandemetry.events.envelope import Event
from tandemetry.events.kafka import kafka_event_publisher
from tandemetry.settings import (
    ClickHouseSettings,
    KafkaSettings,
    ObservabilitySettings,
    ReworkSettings,
    Settings,
)
from tests.cli.support import clickhouse_migration
from tests.fakes import FakeMetrics

pytestmark = pytest.mark.integration

ACCEPTED_ONE = 'tandemetry_consumer_records_total{outcome="accepted"} 1.0'
SCRAPE_TIMEOUT_SECONDS = 30
SCRAPE_INTERVAL_SECONDS = 0.2


async def scrape_until(url: str, expected: str) -> str:
    async with httpx.AsyncClient() as client, asyncio.timeout(SCRAPE_TIMEOUT_SECONDS):
        while True:
            try:
                text = (await client.get(url)).text
            except httpx.ConnectError:
                text = ""
            if expected in text:
                return text
            await asyncio.sleep(SCRAPE_INTERVAL_SECONDS)


async def consume_and_scrape(settings: Settings, event: Event, url: str) -> str:
    await clickhouse_migration(settings.clickhouse, ReworkSettings()).run(argparse.Namespace())
    consuming = asyncio.create_task(commands(settings)["consume"].run(argparse.Namespace()))
    try:
        async with kafka_event_publisher(settings.kafka, FakeMetrics(), NoOpTracer()) as publisher:
            await publisher.publish(event)
        return await scrape_until(url, ACCEPTED_ONE)
    finally:
        consuming.cancel()
        await asyncio.gather(consuming, return_exceptions=True)


def test_consume_counts_a_stored_event_on_its_metrics_port(
    kafka_settings: KafkaSettings,
    clickhouse_settings: ClickHouseSettings,
    unused_tcp_port: int,
    event: Event,
) -> None:
    settings = Settings.model_construct(
        kafka=kafka_settings,
        clickhouse=clickhouse_settings,
        observability=ObservabilitySettings(metrics_port=unused_tcp_port),
    )
    url = f"http://127.0.0.1:{unused_tcp_port}/metrics"
    text = asyncio.run(consume_and_scrape(settings, event, url))
    assert "tandemetry_consumer_batch_records_count 1.0" in text
