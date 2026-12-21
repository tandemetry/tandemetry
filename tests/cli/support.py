import argparse
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from tandemetry.cli.streams import MigrateCommand
from tandemetry.events.envelope import Event
from tandemetry.settings import (
    ClickHouseSettings,
    PostgresSettings,
    RetentionSettings,
    ReworkSettings,
)

NO_ARGUMENTS = argparse.Namespace()
KEEP_FOREVER = RetentionSettings()


class NullSink:
    async def write(self, events: Sequence[Event]) -> None:
        return None


@asynccontextmanager
async def open_null_sink(settings: ClickHouseSettings) -> AsyncIterator[NullSink]:
    yield NullSink()


async def postgres_unchanged(settings: PostgresSettings) -> str | None:
    return None


def clickhouse_migration(
    settings: ClickHouseSettings,
    rework: ReworkSettings,
    retention: RetentionSettings = KEEP_FOREVER,
) -> MigrateCommand:
    return MigrateCommand(settings, rework, retention, PostgresSettings(), postgres_unchanged)
