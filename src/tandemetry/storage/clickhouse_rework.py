from tandemetry.metrics.rework import ReworkIgnoreList
from tandemetry.storage.clickhouse import RowInserter

REWORK_IGNORED_PATHS_TABLE = "rework_ignored_paths"
REWORK_IGNORED_PATHS_COLUMNS = ("patterns", "regex")


class ClickHouseReworkIgnoreStore:
    """Records the rework ignore list that the outcome views read; the newest row wins."""

    def __init__(self, client: RowInserter) -> None:
        self._client = client

    async def write(self, ignores: ReworkIgnoreList) -> None:
        await self._client.insert(
            REWORK_IGNORED_PATHS_TABLE,
            [(list(ignores.paths), ignores.regex)],
            column_names=REWORK_IGNORED_PATHS_COLUMNS,
        )
