import argparse
import asyncio
from collections.abc import Sequence

import pytest

from tandemetry.events.envelope import Event
from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tests.cli.support import clickhouse_migration

pytestmark = pytest.mark.integration


async def migrate_twice_and_write_twice(
    settings: ClickHouseSettings, event: Event
) -> list[Sequence[object]]:
    await clickhouse_migration(settings, ReworkSettings()).run(argparse.Namespace())
    await clickhouse_migration(settings, ReworkSettings()).run(argparse.Namespace())
    async with clickhouse_client(settings) as client:
        store = ClickHouseEventStore(client)
        await store.write([event])
        await store.write([event])
        result = await client.query("SELECT event_id, repo_id, type, occurred_at FROM events FINAL")
        return list(result.result_rows)


def test_same_event_written_twice_is_stored_once(
    clickhouse_settings: ClickHouseSettings, event: Event
) -> None:
    rows = asyncio.run(migrate_twice_and_write_twice(clickhouse_settings, event))
    naive_utc = event.occurred_at.replace(tzinfo=None)
    assert rows == [(event.event_id, event.repo_id, "pull_request", naive_utc)]


REPLACED_VIEWS = (
    "weekly_cohort_metrics",
    "weekly_agent_metrics",
    "weekly_cohort_outcomes",
    "weekly_agent_outcomes",
)


async def views_after_migrating_over(
    settings: ClickHouseSettings, replaced: Sequence[str]
) -> list[str]:
    async with clickhouse_client(settings) as client:
        for view in replaced:
            await client.command(f"CREATE VIEW {view} AS SELECT 1")
        await clickhouse_migration(settings, ReworkSettings()).run(argparse.Namespace())
        result = await client.query(
            "SELECT name FROM system.tables WHERE database = currentDatabase() "
            "AND engine = 'View' AND name LIKE 'weekly_%' ORDER BY name"
        )
        return [row[0] for row in result.result_rows]


def test_migrate_drops_the_replaced_weekly_views(clickhouse_settings: ClickHouseSettings) -> None:
    views = asyncio.run(views_after_migrating_over(clickhouse_settings, REPLACED_VIEWS))
    assert views == ["weekly_metrics", "weekly_outcomes"]
