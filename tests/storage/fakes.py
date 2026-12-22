from collections.abc import Sequence
from typing import Any


class FakeInserter:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[Sequence[Any]], Sequence[str]]] = []

    async def insert(
        self,
        table: str,
        data: Sequence[Sequence[Any]],
        column_names: Sequence[str],
        *,
        settings: dict[str, Any] | None = None,
    ) -> object:
        self.inserts.append((table, list(data), column_names))
        return None
