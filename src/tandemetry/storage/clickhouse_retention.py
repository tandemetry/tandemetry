import re
from typing import Protocol

from tandemetry.settings import RetentionSettings
from tandemetry.storage.clickhouse import EVENTS_TABLE, RowQuerier, SqlExecutor

TABLE_ENGINE = (
    "SELECT engine_full FROM system.tables "
    "WHERE database = currentDatabase() AND name = {table:String}"
)
TABLE_TTL = re.compile(r" TTL (.+?)(?: SETTINGS |$)")


class RetentionClient(SqlExecutor, RowQuerier, Protocol):
    """A client that both reads the table definition and changes it."""


class ClickHouseEventRetention:
    """Keeps the `events` table's TTL equal to the configured retention."""

    def __init__(self, client: RetentionClient) -> None:
        self._client = client

    async def apply(self, retention: RetentionSettings) -> None:
        """Set or remove the TTL, leaving a table that already matches untouched."""
        wanted = (
            f"toDateTime(occurred_at) + toIntervalDay({retention.events_days})"
            if retention.events_days
            else None
        )
        if wanted == await self._current():
            return
        change = "REMOVE TTL" if wanted is None else f"MODIFY TTL {wanted}"
        await self._client.command(f"ALTER TABLE {EVENTS_TABLE} {change}")

    async def _current(self) -> str | None:
        result = await self._client.query(TABLE_ENGINE, {"table": EVENTS_TABLE})
        ttl = TABLE_TTL.search(result.result_rows[0][0])
        return None if ttl is None else ttl.group(1)
