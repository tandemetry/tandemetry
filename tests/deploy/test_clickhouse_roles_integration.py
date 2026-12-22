import asyncio
from datetime import UTC, date, datetime

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from tandemetry.attribution.catalog import configured_catalogs
from tandemetry.attribution.engine import AttributionEngine
from tandemetry.cli.streams import clickhouse_attributor
from tandemetry.events.payloads import PullRequestAction
from tandemetry.metrics.report import WeekRange
from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import ClickHouseEventStore, clickhouse_client
from tandemetry.storage.clickhouse_metrics import ClickHouseMetricsReader
from tests.cli.support import NO_ARGUMENTS, clickhouse_migration
from tests.conftest import as_workload
from tests.storage.metrics_events import REPO, merged, pull_request

pytestmark = pytest.mark.integration

NUMBER = 4242
OPENED_AT = datetime(2026, 6, 1, 9, 0, tzinfo=UTC)
WEEK = date(2026, 6, 1)
EVENTS = [
    pull_request(NUMBER, PullRequestAction.OPENED, OPENED_AT),
    *merged(NUMBER, OPENED_AT, ["a.py"]),
]
SCRATCH_TABLE = "CREATE TABLE scratch (id UInt8) ENGINE = Memory"
DENIED = [
    ("consume", "SELECT count() FROM events"),
    ("consume", "INSERT INTO pull_request_attributions (repo_id) VALUES (1)"),
    ("consume", SCRATCH_TABLE),
    ("consume", "ALTER TABLE events MODIFY TTL toDateTime(occurred_at)"),
    ("attribute", "INSERT INTO rework_ignored_paths (regex) VALUES ('x')"),
    ("attribute", "DROP VIEW weekly_metrics"),
    ("attribute", SCRATCH_TABLE),
    ("serve", "INSERT INTO events (repo_id) VALUES (1)"),
    ("serve", "INSERT INTO pull_request_attributions (repo_id) VALUES (1)"),
    ("serve", SCRATCH_TABLE),
    ("serve", "SELECT 1 SETTINGS readonly = 0"),
    ("serve", "SELECT count() FROM system.users"),
    ("serve", "SELECT count() FROM system.query_log"),
    ("serve", "SELECT 1 SETTINGS max_execution_time = 3600"),
    ("migrate", "TRUNCATE TABLE events"),
    ("migrate", "ALTER TABLE events DELETE WHERE 1"),
    ("migrate", "ALTER TABLE pull_request_attributions MODIFY TTL toDateTime(attributed_at)"),
    ("migrate", "CREATE DATABASE scratch"),
    ("migrate", "SELECT * FROM url('http://example.com', CSV, 'a String')"),
]


async def migrate(settings: ClickHouseSettings) -> None:
    await clickhouse_migration(settings, ReworkSettings()).run(NO_ARGUMENTS)


async def consume(settings: ClickHouseSettings) -> None:
    async with clickhouse_client(settings) as client:
        await ClickHouseEventStore(client).write(EVENTS)


async def attribute(settings: ClickHouseSettings) -> None:
    engine = AttributionEngine(configured_catalogs(None))
    async with clickhouse_attributor(settings, engine) as attributor:
        await attributor.write(EVENTS)


async def serve(settings: ClickHouseSettings) -> int:
    async with clickhouse_client(settings) as client:
        weeks = await ClickHouseMetricsReader(client).cohort_weeks(
            WeekRange(start=WEEK, end=WEEK), REPO
        )
    return sum(week.merged for week in weeks)


async def command(settings: ClickHouseSettings, sql: str) -> None:
    async with clickhouse_client(settings) as client:
        await client.command(sql)


@pytest.fixture
def migrated(clickhouse_server: ClickHouseSettings) -> ClickHouseSettings:
    asyncio.run(migrate(as_workload(clickhouse_server, "migrate")))
    return clickhouse_server


def test_migrate_applies_every_migration_twice(migrated: ClickHouseSettings) -> None:
    asyncio.run(migrate(as_workload(migrated, "migrate")))


def test_each_workload_does_its_part_of_the_pipeline_as_its_own_user(
    migrated: ClickHouseSettings,
) -> None:
    asyncio.run(consume(as_workload(migrated, "consume")))
    asyncio.run(attribute(as_workload(migrated, "attribute")))
    assert asyncio.run(serve(as_workload(migrated, "serve"))) >= 1


@pytest.mark.parametrize(("workload", "sql"), DENIED)
def test_each_workload_is_refused_what_its_role_does_not_need(
    migrated: ClickHouseSettings, workload: str, sql: str
) -> None:
    with pytest.raises(
        DatabaseError,
        match=r"ACCESS_DENIED|Not enough privileges|readonly|SETTING_CONSTRAINT_VIOLATION",
    ):
        asyncio.run(command(as_workload(migrated, workload), sql))
