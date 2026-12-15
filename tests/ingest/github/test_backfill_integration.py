import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from aiokafka import AIOKafkaConsumer
from pydantic import SecretStr

from tandemetry.cli.base import Cli
from tandemetry.cli.github import BackfillCommand
from tandemetry.events.envelope import Event
from tandemetry.ingest.github.ports import GitHubMetrics
from tandemetry.ingest.github.rest import PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.webhooks import PullRequestData
from tandemetry.settings import GitHubSettings, KafkaSettings
from tests.fakes import FakeMetrics
from tests.ingest.github.fakes import REPOSITORY, FakeHistoryApi
from tests.ingest.github.support import Payload

pytestmark = pytest.mark.integration

RECEIVE_TIMEOUT_SECONDS = 30
APP = GitHubSettings(client_id="Iv1.client", private_key=SecretStr("pem"))


async def receive(settings: KafkaSettings, count: int) -> list[Event]:
    consumer = AIOKafkaConsumer(
        settings.events_topic,
        bootstrap_servers=settings.bootstrap_servers,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        received: list[Event] = []
        async with asyncio.timeout(RECEIVE_TIMEOUT_SECONDS):
            async for message in consumer:
                received.append(Event.model_validate_json(message.value))
                if len(received) == count:
                    return received
        return received
    finally:
        await consumer.stop()


def test_backfill_publishes_to_kafka_and_a_rerun_repeats_the_same_ids(
    kafka_settings: KafkaSettings,
    merged_payload: Payload,
    commits: list[PullRequestCommit],
    files: list[PullRequestFile],
    capsys: pytest.CaptureFixture[str],
) -> None:
    api = FakeHistoryApi(
        [PullRequestData.model_validate(merged_payload["pull_request"])], commits, files
    )

    @asynccontextmanager
    async def open_api(
        settings: GitHubSettings, metrics: GitHubMetrics
    ) -> AsyncIterator[FakeHistoryApi]:
        yield api

    cli = Cli(
        "9.9.9",
        {"backfill": BackfillCommand(kafka_settings, APP, FakeMetrics(), open_api=open_api)},
    )
    argv = ["backfill", "--installation", "1", "--repo", "octocat/Hello-World"]
    assert cli.run(argv) == 0
    assert cli.run(argv) == 0

    per_run = 2 + len(commits) + 1
    received = asyncio.run(receive(kafka_settings, 2 * per_run))
    assert len(received) == 2 * per_run
    assert len({event.event_id for event in received}) == per_run
    assert {event.repo_id for event in received} == {REPOSITORY.id}
    output = capsys.readouterr().out
    assert (
        f"backfilled #1347 ({per_run} events); resume with --since 2011-01-27T06:15:00+00:00"
        in output
    )
