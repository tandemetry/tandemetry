import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest

from tandemetry.settings import RetentionSettings
from tandemetry.storage.clickhouse_retention import ClickHouseEventRetention

ENGINE = "ReplacingMergeTree PARTITION BY toYYYYMM(occurred_at) ORDER BY (repo_id, event_id)"
SETTINGS = " SETTINGS index_granularity = 8192"
A_YEAR = "toDateTime(occurred_at) + toIntervalDay(365)"


@dataclass
class EngineRow:
    engine: str
    column_names: Sequence[str] = ("engine_full",)

    @property
    def result_rows(self) -> Sequence[Sequence[Any]]:
        return [(self.engine,)]


@dataclass
class FakeRetentionClient:
    engine: str
    commands: list[str] = field(default_factory=list)

    async def query(self, query: str, parameters: dict[str, Any]) -> EngineRow:
        return EngineRow(self.engine)

    async def command(self, cmd: str) -> object:
        self.commands.append(cmd)
        return None


@pytest.mark.parametrize(
    ("ttl", "days", "commands"),
    [
        ("", 0, []),
        (f" TTL {A_YEAR}", 365, []),
        ("", 365, [f"ALTER TABLE events MODIFY TTL {A_YEAR}"]),
        (
            f" TTL {A_YEAR}",
            180,
            ["ALTER TABLE events MODIFY TTL toDateTime(occurred_at) + toIntervalDay(180)"],
        ),
        (f" TTL {A_YEAR}", 0, ["ALTER TABLE events REMOVE TTL"]),
    ],
)
@pytest.mark.parametrize("settings", ["", SETTINGS])
def test_the_table_is_altered_only_when_its_ttl_differs(
    ttl: str, days: int, commands: list[str], settings: str
) -> None:
    client = FakeRetentionClient(f"{ENGINE}{ttl}{settings}")
    asyncio.run(ClickHouseEventRetention(client).apply(RetentionSettings(events_days=days)))
    assert client.commands == commands
