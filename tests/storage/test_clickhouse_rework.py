import asyncio

from tandemetry.metrics.rework import ReworkIgnoreList
from tandemetry.storage.clickhouse_rework import (
    REWORK_IGNORED_PATHS_COLUMNS,
    REWORK_IGNORED_PATHS_TABLE,
    ClickHouseReworkIgnoreStore,
)
from tests.storage.fakes import FakeInserter


def test_the_list_is_written_as_one_row_of_patterns_and_regex() -> None:
    ignores = ReworkIgnoreList(paths=("uv.lock", "docs/"))
    inserter = FakeInserter()
    asyncio.run(ClickHouseReworkIgnoreStore(inserter).write(ignores))
    assert inserter.inserts == [
        (
            REWORK_IGNORED_PATHS_TABLE,
            [(["uv.lock", "docs/"], ignores.regex)],
            REWORK_IGNORED_PATHS_COLUMNS,
        )
    ]
