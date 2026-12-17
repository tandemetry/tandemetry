import argparse
import asyncio
import uuid

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError

from tandemetry.settings import ClickHouseSettings, ReworkSettings
from tandemetry.storage.clickhouse import clickhouse_client
from tests.cli.support import clickhouse_migration

pytestmark = pytest.mark.integration

METRIC_VIEWS = ("weekly_metrics", "weekly_outcomes")
WRITES = (
    "INSERT INTO events (event_id) VALUES ('x')",
    "CREATE TABLE grafana_scratch (id UInt8) ENGINE = Memory",
    "DROP VIEW weekly_metrics",
    "TRUNCATE TABLE events",
    "CREATE DATABASE grafana_scratch",
    "SELECT * FROM url('http://example.com', CSV, 'a String')",
)
RAISED_SETTINGS = (
    "readonly = 0",
    "max_execution_time = 3600",
    "max_execution_time = 0",
    "max_memory_usage = 100000000000",
    "max_memory_usage = 0",
    "max_result_rows = 0",
    "max_concurrent_queries_for_user = 0",
)


async def migrate(admin: ClickHouseSettings) -> None:
    await clickhouse_migration(admin, ReworkSettings()).run(argparse.Namespace())


async def select_count(settings: ClickHouseSettings, table: str) -> int:
    async with clickhouse_client(settings) as client:
        result = await client.query(
            "SELECT count() FROM {table:Identifier}", parameters={"table": table}
        )
        count: int = result.result_rows[0][0]
        return count


async def command(settings: ClickHouseSettings, sql: str) -> None:
    async with clickhouse_client(settings) as client:
        await client.command(sql)


@pytest.fixture
def grafana(
    clickhouse_server: ClickHouseSettings, clickhouse_grafana_settings: ClickHouseSettings
) -> ClickHouseSettings:
    asyncio.run(migrate(clickhouse_server))
    return clickhouse_grafana_settings


@pytest.mark.parametrize("view", METRIC_VIEWS)
def test_grafana_reads_the_metric_views(grafana: ClickHouseSettings, view: str) -> None:
    assert asyncio.run(select_count(grafana, view)) == 0


@pytest.mark.parametrize("sql", WRITES)
def test_grafana_cannot_write_or_change_the_schema(grafana: ClickHouseSettings, sql: str) -> None:
    with pytest.raises(DatabaseError, match=r"readonly|ACCESS_DENIED|Not enough privileges"):
        asyncio.run(command(grafana, sql))


@pytest.mark.parametrize("setting", RAISED_SETTINGS)
def test_grafana_cannot_lift_its_limits(grafana: ClickHouseSettings, setting: str) -> None:
    with pytest.raises(DatabaseError, match=r"SETTING_CONSTRAINT_VIOLATION|READONLY"):
        asyncio.run(command(grafana, f"SELECT 1 SETTINGS {setting}"))


def test_grafana_cannot_read_other_databases(
    grafana: ClickHouseSettings, clickhouse_server: ClickHouseSettings
) -> None:
    other = f"other_{uuid.uuid4().hex}"
    asyncio.run(command(clickhouse_server, f"CREATE DATABASE {other}"))
    try:
        asyncio.run(
            command(clickhouse_server, f"CREATE TABLE {other}.t (id UInt8) ENGINE = Memory")
        )
        with pytest.raises(DatabaseError, match=r"ACCESS_DENIED|Not enough privileges"):
            asyncio.run(select_count(grafana.model_copy(update={"database": other}), "t"))
    finally:
        asyncio.run(command(clickhouse_server, f"DROP DATABASE {other}"))
