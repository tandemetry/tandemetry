from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from tandemetry.events.envelope import Event


class EventSink(Protocol):
    async def write(self, events: Sequence[Event]) -> None:
        """Persist events; writing an already stored event must be harmless."""


class EventPublisher(Protocol):
    async def publish(self, event: Event) -> None:
        """Hand an event to the stream; publishing it again is allowed, sinks dedupe by id."""


@dataclass(frozen=True)
class Record:
    topic: str
    partition: int
    offset: int
    value: bytes
    headers: tuple[tuple[str, bytes | None], ...] = ()
    key: bytes | None = None


class BatchMetrics(Protocol):
    def batch_done(self, records: int, rejected: int, seconds: float) -> None:
        """Record one processed batch."""


class LagMetrics(Protocol):
    def partition_lag(self, topic: str, partition: int, records: int) -> None:
        """Record how many records of an assigned partition are not yet fetched."""

    def partition_unassigned(self, topic: str, partition: int) -> None:
        """Forget the lag of a partition this consumer no longer reads."""


class ConsumerMetrics(BatchMetrics, LagMetrics, Protocol): ...


class PublishMetrics(Protocol):
    def published(self, topic: str) -> None:
        """Record one message the broker acknowledged on `topic`."""

    def publish_failed(self, topic: str) -> None:
        """Record one message the broker did not take on `topic`."""


class BatchSource(Protocol):
    async def next_batch(self) -> Sequence[Record]:
        """The next records of the stream; empty when none arrived in time."""

    async def commit(self) -> None:
        """Mark every record returned so far as processed."""
