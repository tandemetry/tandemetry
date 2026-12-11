import argparse
import asyncio
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from testcontainers.core.container import DockerContainer

from tandemetry.attribution.catalog import SignatureCatalogLoader
from tandemetry.attribution.engine import AttributionEngine
from tandemetry.cli import MigrateCommand
from tandemetry.events.consumer import EventConsumer
from tandemetry.events.envelope import Event, EventPayload, Source
from tandemetry.events.kafka import kafka_attribution_source, kafka_event_publisher
from tandemetry.events.payloads import Commit, PullRequest, PullRequestAction
from tandemetry.settings import ClickHouseSettings, KafkaSettings, ReworkSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tandemetry.storage.clickhouse_attribution import clickhouse_attributor

pytestmark = pytest.mark.integration

CONSUME_TIMEOUT_SECONDS = 30
OPENED_AT = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
CLAUDE_TRAILER = "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
HUMAN_PULL_REQUEST = PullRequest(
    number=7,
    action=PullRequestAction.OPENED,
    author="octocat",
    body="Fixes a bug.",
    head_branch="fix/login",
    labels=(),
)
AGENT_COMMIT = Commit(
    sha=f"{1:040x}",
    pull_request=7,
    author_login="octocat",
    author_email="dev@example.com",
    message=f"Fix the bug\n\n{CLAUDE_TRAILER}\n",
)


def event(occurred_at: datetime, payload: EventPayload) -> Event:
    return Event.create(Source.GITHUB, 1296269, "acme/widgets", occurred_at, payload)


async def publish(kafka: KafkaSettings, event: Event) -> None:
    async with kafka_event_publisher(kafka) as publisher:
        await publisher.publish(event)


async def attribute(kafka: KafkaSettings, clickhouse: ClickHouseSettings, expected: int) -> None:
    engine = AttributionEngine([SignatureCatalogLoader().load()])
    async with (
        clickhouse_attributor(clickhouse, engine) as attributor,
        kafka_attribution_source(kafka) as source,
    ):
        consumer = EventConsumer(source, attributor)
        consumed = 0
        async with asyncio.timeout(CONSUME_TIMEOUT_SECONDS):
            while consumed < expected:
                consumed += await consumer.run_once()


async def attributions(clickhouse: ClickHouseSettings) -> list[Sequence[object]]:
    async with clickhouse_client(clickhouse) as client:
        result = await client.query(
            "SELECT pull_request, label, agent FROM pull_request_attributions FINAL"
        )
        return list(result.result_rows)


def reset_attribution_offsets(broker: DockerContainer, kafka: KafkaSettings) -> None:
    reset = broker.exec(
        [
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--group",
            kafka.attribution_group,
            "--topic",
            kafka.events_topic,
            "--reset-offsets",
            "--to-earliest",
            "--execute",
        ]
    )
    assert reset.exit_code == 0, reset.output


def test_a_late_agent_commit_re_attributes_the_pull_request_and_replay_keeps_one_row(
    kafka_broker: tuple[DockerContainer, str],
    kafka_settings: KafkaSettings,
    clickhouse_settings: ClickHouseSettings,
) -> None:
    kafka = kafka_settings.model_copy(update={"attribution_group": f"attr-{uuid.uuid4().hex}"})
    asyncio.run(MigrateCommand(clickhouse_settings, ReworkSettings()).run(argparse.Namespace()))

    asyncio.run(publish(kafka, event(OPENED_AT, HUMAN_PULL_REQUEST)))
    asyncio.run(attribute(kafka, clickhouse_settings, expected=1))
    assert asyncio.run(attributions(clickhouse_settings)) == [(7, "human", None)]

    asyncio.run(publish(kafka, event(OPENED_AT + timedelta(minutes=5), AGENT_COMMIT)))
    asyncio.run(attribute(kafka, clickhouse_settings, expected=1))
    assert asyncio.run(attributions(clickhouse_settings)) == [(7, "agent", "Claude Code")]

    reset_attribution_offsets(kafka_broker[0], kafka)
    asyncio.run(attribute(kafka, clickhouse_settings, expected=2))
    assert asyncio.run(attributions(clickhouse_settings)) == [(7, "agent", "Claude Code")]
