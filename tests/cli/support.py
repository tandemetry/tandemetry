import argparse
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from tandemetry.cli.streams import MigrateCommand
from tandemetry.events.envelope import Event
from tandemetry.settings import ClickHouseSettings, PostgresSettings, ReworkSettings

NO_ARGUMENTS = argparse.Namespace()


class NullSink:
    async def write(self, events: Sequence[Event]) -> None:
        return None


@asynccontextmanager
async def open_null_sink(settings: ClickHouseSettings) -> AsyncIterator[NullSink]:
    yield NullSink()


async def postgres_unchanged(settings: PostgresSettings) -> str | None:
    return None


def clickhouse_migration(settings: ClickHouseSettings, rework: ReworkSettings) -> MigrateCommand:
    return MigrateCommand(settings, rework, PostgresSettings(), postgres_unchanged)
