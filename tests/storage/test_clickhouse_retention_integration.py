import asyncio
from datetime import timedelta

import pytest

from tandemetry.clock import utc_now
from tandemetry.events.payloads import PullRequestAction
from tandemetry.settings import ClickHouseSettings, RetentionSettings, ReworkSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tests.cli.support import KEEP_FOREVER, NO_ARGUMENTS, clickhouse_migration
from tests.conftest import as_workload
from tests.storage.metrics_events import pull_request

pytestmark = pytest.mark.integration

HALF_A_YEAR = RetentionSettings(events_days=180)
A_YEAR = RetentionSettings(events_days=365)
AGES = {1: 400, 2: 200, 3: 10}


async def migrate(settings: ClickHouseSettings, retention: RetentionSettings) -> None:
    await clickhouse_migration(settings, ReworkSettings(), retention).run(NO_ARGUMENTS)


async def store_events(settings: ClickHouseSettings) -> None:
    events = [
        pull_request(number, PullRequestAction.OPENED, utc_now() - timedelta(days=age))
        for number, age in AGES.items()
    ]
    async with clickhouse_client(settings) as client:
        await ClickHouseEventStore(client).write(events)


async def kept(settings: ClickHouseSettings) -> list[int]:
    async with clickhouse_client(settings) as client:
        await client.command("OPTIMIZE TABLE events FINAL")
        result = await client.query(
            "SELECT DISTINCT JSONExtractUInt(payload, 'number') AS number "
            "FROM events ORDER BY number"
        )
    return [row[0] for row in result.result_rows]


async def kept_after(settings: ClickHouseSettings, *retentions: RetentionSettings) -> list[int]:
    await migrate(settings, KEEP_FOREVER)
    await store_events(settings)
    for retention in retentions:
        await migrate(settings, retention)
    return await kept(settings)


def test_events_are_kept_forever_by_default(clickhouse_settings: ClickHouseSettings) -> None:
    assert asyncio.run(kept_after(clickhouse_settings, KEEP_FOREVER)) == [1, 2, 3]


def test_only_events_older_than_the_retention_are_deleted(
    clickhouse_settings: ClickHouseSettings,
) -> None:
    assert asyncio.run(kept_after(clickhouse_settings, A_YEAR)) == [2, 3]


def test_the_latest_migrate_decides_the_retention(clickhouse_settings: ClickHouseSettings) -> None:
    assert asyncio.run(kept_after(clickhouse_settings, A_YEAR, HALF_A_YEAR)) == [3]


async def kept_after_removal(settings: ClickHouseSettings) -> list[int]:
    await migrate(settings, A_YEAR)
    await migrate(settings, KEEP_FOREVER)
    await store_events(settings)
    return await kept(settings)


def test_going_back_to_forever_stops_the_deletion(clickhouse_settings: ClickHouseSettings) -> None:
    assert asyncio.run(kept_after_removal(clickhouse_settings)) == [1, 2, 3]


async def set_and_remove(settings: ClickHouseSettings) -> None:
    await migrate(settings, A_YEAR)
    await migrate(settings, KEEP_FOREVER)


def test_the_migrate_user_may_change_the_retention(clickhouse_server: ClickHouseSettings) -> None:
    asyncio.run(set_and_remove(as_workload(clickhouse_server, "migrate")))
