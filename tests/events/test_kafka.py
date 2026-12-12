import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from tandemetry.events.envelope import Event
from tandemetry.events.kafka import ConsumedMessage, KafkaBatchSource, KafkaRepositoryPublisher
from tandemetry.events.ports import Record
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.ingest.github.raw import RawWebhook


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    value: bytes | None


class FakeFetcher:
    def __init__(self, batches: Mapping[object, Sequence[ConsumedMessage]]) -> None:
        self._batches = batches
        self.requests: list[tuple[int, int]] = []

    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> Mapping[object, Sequence[ConsumedMessage]]:
        self.requests.append((timeout_ms, max_records))
        return self._batches

    async def commit(self) -> None:
        return None


def test_next_batch_flattens_partitions_and_maps_tombstones() -> None:
    fetcher = FakeFetcher(
        {
            0: [Message("events", 0, 5, b"a"), Message("events", 0, 6, None)],
            1: [Message("events", 1, 9, b"b")],
        }
    )
    records = asyncio.run(KafkaBatchSource(fetcher, timeout_ms=250, max_records=50).next_batch())
    assert records == [
        Record("events", 0, 5, b"a"),
        Record("events", 0, 6, b""),
        Record("events", 1, 9, b"b"),
    ]
    assert fetcher.requests == [(250, 50)]


class FakeSender:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes, bytes]] = []

    async def send_and_wait(self, topic: str, value: bytes, key: bytes) -> object:
        self.sent.append((topic, value, key))
        return None


def test_an_event_is_sent_keyed_by_repository() -> None:
    sender = FakeSender()
    asyncio.run(KafkaRepositoryPublisher[Event](sender, "events.normalized").publish(SAMPLE_EVENT))
    [(topic, value, key)] = sender.sent
    assert (topic, key) == ("events.normalized", str(SAMPLE_EVENT.repo_id).encode())
    assert Event.model_validate_json(value) == SAMPLE_EVENT


def test_a_raw_webhook_is_sent_keyed_by_repository() -> None:
    webhook = RawWebhook(delivery_id="d-1", event="pull_request", repo_id=1296269, body="{}")
    sender = FakeSender()
    asyncio.run(KafkaRepositoryPublisher[RawWebhook](sender, "raw.github").publish(webhook))
    [(topic, value, key)] = sender.sent
    assert (topic, key) == ("raw.github", b"1296269")
    assert RawWebhook.model_validate_json(value) == webhook
