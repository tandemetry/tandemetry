import argparse
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

from tandemetry.events.envelope import Event
from tandemetry.settings import ClickHouseSettings

NO_ARGUMENTS = argparse.Namespace()


class FakePublisher:
    def __init__(self) -> None:
        self.published: list[Event] = []

    async def publish(self, event: Event) -> None:
        self.published.append(event)


class NullSink:
    async def write(self, events: Sequence[Event]) -> None:
        return None


@asynccontextmanager
async def open_null_sink(settings: ClickHouseSettings) -> AsyncIterator[NullSink]:
    yield NullSink()
