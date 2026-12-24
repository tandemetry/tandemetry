from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from tandemetry.events.ports import Record

HEADER_PREFIX = "tandemetry-dlq-"
ORIGIN_HEADERS = frozenset(f"{HEADER_PREFIX}{name}" for name in ("topic", "partition", "offset"))
MAX_ERROR_LENGTH = 1024

RecordHeaders = Sequence[tuple[str, bytes | None]]


class DeadLetterReason(StrEnum):
    INVALID_RECORD = "invalid_record"
    INVALID_WEBHOOK = "invalid_webhook"
    NOT_FOUND = "not_found"
    UNPROCESSABLE = "unprocessable"


@dataclass(frozen=True)
class DeadLetter:
    """A record that fails on its own, whatever the state of the services around it."""

    record: Record
    reason: DeadLetterReason
    error: str


class DeadLetterQueue(Protocol):
    async def put(self, letter: DeadLetter) -> None:
        """Keep a record for a later replay; putting it again is allowed."""


class DeadLetterSource(Protocol):
    async def next_batch(self) -> Sequence[Record]:
        """The next dead letters; empty once every one present at the start was returned."""

    async def commit(self) -> None:
        """Mark every dead letter returned so far as replayed."""


class RecordPublisher(Protocol):
    async def publish(self, record: Record) -> None:
        """Hand a record back to the stream it came from."""


def dead_letter_headers(
    letter: DeadLetter, group: str, failed_at: datetime
) -> list[tuple[str, bytes | None]]:
    """The record's own headers followed by where, when and why it failed."""
    record = letter.record
    details = {
        "reason": letter.reason.value,
        "error": letter.error[:MAX_ERROR_LENGTH],
        "group": group,
        "topic": record.topic,
        "partition": str(record.partition),
        "offset": str(record.offset),
        "failed-at": failed_at.isoformat(),
    }
    return [
        *record.headers,
        *((f"{HEADER_PREFIX}{name}", value.encode()) for name, value in details.items()),
    ]


def original_headers(headers: RecordHeaders) -> list[tuple[str, bytes | None]]:
    """The headers a dead letter had before it failed."""
    return [(name, value) for name, value in headers if not name.startswith(HEADER_PREFIX)]


def origin(record: Record) -> RecordHeaders:
    """The headers naming the position a dead letter was read from; empty without them."""
    return tuple(header for header in record.headers if header[0] in ORIGIN_HEADERS)


class DeadLetterReplay:
    """Copies dead letters back to their stream, once for all the groups that rejected a record."""

    def __init__(self, source: DeadLetterSource, publisher: RecordPublisher) -> None:
        self._source = source
        self._publisher = publisher

    async def run(self) -> int:
        """Replay every dead letter present at the start; the number of records published."""
        replayed = 0
        seen: set[RecordHeaders] = set()
        while records := await self._source.next_batch():
            for record in records:
                position = origin(record)
                if position and position in seen:
                    continue
                await self._publisher.publish(record)
                seen.add(position)
                replayed += 1
            await self._source.commit()
        return replayed
