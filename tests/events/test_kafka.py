import asyncio
import ssl
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from aiokafka.errors import IllegalStateError, KafkaConnectionError
from aiokafka.structs import TopicPartition
from opentelemetry.trace import NoOpTracer, SpanKind, StatusCode
from pydantic import SecretStr

from tandemetry.events.envelope import Event
from tandemetry.events.kafka import (
    ConsumedMessage,
    KafkaBatchSource,
    KafkaRepositoryPublisher,
    connection_options,
)
from tandemetry.events.ports import Record
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.settings import KafkaSettings
from tests.fakes import FakeMetrics, FakeSender, RecordedSpans
from tests.tls_certificates import issue_tls_files


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    value: bytes | None
    headers: Sequence[tuple[str, bytes | None]] = ()
    key: bytes | None = None


class FakeFetcher:
    def __init__(
        self,
        batches: Mapping[object, Sequence[ConsumedMessage]],
        offsets: Mapping[TopicPartition, tuple[int | None, int | None]] | None = None,
    ) -> None:
        self._batches = batches
        self.offsets: dict[TopicPartition, tuple[int | None, int | None]] = dict(offsets or {})
        self.requests: list[tuple[int, int]] = []

    async def getmany(
        self, *, timeout_ms: int, max_records: int
    ) -> Mapping[object, Sequence[ConsumedMessage]]:
        self.requests.append((timeout_ms, max_records))
        return self._batches

    async def commit(self) -> None:
        return None

    def assignment(self) -> set[TopicPartition]:
        return set(self.offsets)

    def highwater(self, partition: TopicPartition) -> int | None:
        return self.offsets[partition][0]

    async def position(self, partition: TopicPartition) -> int:
        position = self.offsets[partition][1]
        if position is None:
            raise IllegalStateError("revoked")
        return position


def test_next_batch_flattens_partitions_and_maps_tombstones() -> None:
    fetcher = FakeFetcher(
        {
            0: [Message("events", 0, 5, b"a"), Message("events", 0, 6, None)],
            1: [Message("events", 1, 9, b"b")],
        }
    )
    source = KafkaBatchSource(fetcher, timeout_ms=250, max_records=50, metrics=FakeMetrics())
    records = asyncio.run(source.next_batch())
    assert records == [
        Record("events", 0, 5, b"a"),
        Record("events", 0, 6, b""),
        Record("events", 1, 9, b"b"),
    ]
    assert fetcher.requests == [(250, 50)]


def test_next_batch_keeps_record_headers_and_key() -> None:
    headers = [("traceparent", b"00-abc-def-01")]
    fetcher = FakeFetcher({0: [Message("events", 0, 5, b"a", headers, b"7")]})
    source = KafkaBatchSource(fetcher, timeout_ms=250, max_records=50, metrics=FakeMetrics())
    [record] = asyncio.run(source.next_batch())
    assert record.headers == (("traceparent", b"00-abc-def-01"),)
    assert record.key == b"7"


def test_an_event_is_sent_keyed_by_repository() -> None:
    sender = FakeSender()
    asyncio.run(
        KafkaRepositoryPublisher[Event](
            sender, "events.normalized", FakeMetrics(), NoOpTracer()
        ).publish(SAMPLE_EVENT)
    )
    [(topic, value, key, _)] = sender.sent
    assert (topic, key) == ("events.normalized", str(SAMPLE_EVENT.repo_id).encode())
    assert Event.model_validate_json(value) == SAMPLE_EVENT


def test_a_raw_webhook_is_sent_keyed_by_repository() -> None:
    webhook = RawWebhook(delivery_id="d-1", event="pull_request", repo_id=1296269, body="{}")
    sender = FakeSender()
    asyncio.run(
        KafkaRepositoryPublisher[RawWebhook](
            sender, "raw.github", FakeMetrics(), NoOpTracer()
        ).publish(webhook)
    )
    [(topic, value, key, _)] = sender.sent
    assert (topic, key) == ("raw.github", b"1296269")
    assert RawWebhook.model_validate_json(value) == webhook


def test_an_acknowledged_message_is_counted_for_its_topic() -> None:
    metrics = FakeMetrics()
    publisher = KafkaRepositoryPublisher[Event](
        FakeSender(), "events.normalized", metrics, NoOpTracer()
    )
    asyncio.run(publisher.publish(SAMPLE_EVENT))
    assert (metrics.published_to, metrics.failed_to) == (["events.normalized"], [])


def test_a_refused_message_is_counted_as_failed_and_the_error_kept() -> None:
    metrics = FakeMetrics()
    sender = FakeSender(KafkaConnectionError())
    publisher = KafkaRepositoryPublisher[Event](sender, "events.normalized", metrics, NoOpTracer())
    with pytest.raises(KafkaConnectionError):
        asyncio.run(publisher.publish(SAMPLE_EVENT))
    assert (metrics.published_to, metrics.failed_to) == ([], ["events.normalized"])


FIRST, SECOND = TopicPartition("events", 0), TopicPartition("events", 1)


def lag_source(fetcher: FakeFetcher, metrics: FakeMetrics) -> KafkaBatchSource:
    return KafkaBatchSource(fetcher, timeout_ms=10, max_records=10, metrics=metrics)


def test_lag_is_the_highwater_minus_the_position_of_each_assigned_partition() -> None:
    metrics = FakeMetrics()
    fetcher = FakeFetcher({}, {FIRST: (120, 100), SECOND: (7, 7)})
    asyncio.run(lag_source(fetcher, metrics).next_batch())
    assert metrics.lags == {("events", 0): 20, ("events", 1): 0}


def test_a_partition_not_fetched_yet_has_no_lag() -> None:
    metrics = FakeMetrics()
    fetcher = FakeFetcher({}, {FIRST: (None, 0), SECOND: (7, 5)})
    asyncio.run(lag_source(fetcher, metrics).next_batch())
    assert metrics.lags == {("events", 1): 2}


def test_a_partition_no_longer_assigned_loses_its_lag() -> None:
    metrics = FakeMetrics()
    fetcher = FakeFetcher({}, {FIRST: (120, 100), SECOND: (7, 5)})
    source = lag_source(fetcher, metrics)
    asyncio.run(source.next_batch())
    del fetcher.offsets[SECOND]
    asyncio.run(source.next_batch())
    assert metrics.lags == {("events", 0): 20}


def test_a_partition_revoked_while_measuring_loses_its_lag() -> None:
    metrics = FakeMetrics()
    fetcher = FakeFetcher({}, {FIRST: (120, 100), SECOND: (7, 5)})
    source = lag_source(fetcher, metrics)
    asyncio.run(source.next_batch())
    fetcher.offsets[FIRST] = (120, None)
    asyncio.run(source.next_batch())
    assert metrics.lags == {("events", 1): 2}


def test_a_message_sent_in_a_trace_carries_the_send_span_in_headers_not_the_body() -> None:
    spans, sender = RecordedSpans(), FakeSender()
    publisher = KafkaRepositoryPublisher[Event](
        sender, "events.normalized", FakeMetrics(), spans.tracer
    )

    async def publish_in_a_trace() -> None:
        with spans.tracer.start_as_current_span("parent"):
            await publisher.publish(SAMPLE_EVENT)

    asyncio.run(publish_in_a_trace())
    [(_, value, _, headers)] = sender.sent
    parent, send = spans.one("parent"), spans.one("send events.normalized")
    trace_id, span_id = f"{send.context.trace_id:032x}", f"{send.context.span_id:016x}"
    flags = f"{send.context.trace_flags:02x}"
    assert headers == [("traceparent", f"00-{trace_id}-{span_id}-{flags}".encode())]
    assert (send.kind, send.parent, send.context.trace_id) == (
        SpanKind.PRODUCER,
        parent.context,
        parent.context.trace_id,
    )
    assert send.attributes == {
        "messaging.system": "kafka",
        "messaging.destination.name": "events.normalized",
        "messaging.operation.type": "send",
    }
    assert b"traceparent" not in value


def test_without_tracing_no_headers_are_sent() -> None:
    sender = FakeSender()
    publisher = KafkaRepositoryPublisher[Event](
        sender, "events.normalized", FakeMetrics(), NoOpTracer()
    )
    asyncio.run(publisher.publish(SAMPLE_EVENT))
    [(_, _, _, headers)] = sender.sent
    assert headers == []


def test_a_refused_send_is_a_failed_span_without_the_error_message() -> None:
    spans = RecordedSpans()
    sender = FakeSender(KafkaConnectionError("broker kafka.internal.example unreachable"))
    publisher = KafkaRepositoryPublisher[Event](
        sender, "events.normalized", FakeMetrics(), spans.tracer
    )
    with pytest.raises(KafkaConnectionError):
        asyncio.run(publisher.publish(SAMPLE_EVENT))
    send = spans.one("send events.normalized")
    assert send.attributes is not None
    assert (send.status.status_code, send.attributes["error.type"], send.events) == (
        StatusCode.ERROR,
        "KafkaConnectionError",
        (),
    )
    assert "kafka.internal" not in f"{send.status.description}"


def test_plaintext_clients_carry_no_credentials() -> None:
    options = connection_options(KafkaSettings(bootstrap_servers="kafka:9092"))
    assert options == {"bootstrap_servers": "kafka:9092", "security_protocol": "PLAINTEXT"}


def test_sasl_ssl_clients_authenticate_with_scram_over_a_verifying_context(
    tmp_path: Path,
) -> None:
    files = issue_tls_files(tmp_path)
    settings = KafkaSettings(
        security_protocol="SASL_SSL",
        sasl_username="tandemetry_consume",
        sasl_password=SecretStr("scram-secret"),
        ca_file=files.ca,
    )
    options = connection_options(settings)
    context = options.pop("ssl_context")
    assert options == {
        "bootstrap_servers": settings.bootstrap_servers,
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": "tandemetry_consume",
        "sasl_plain_password": "scram-secret",
    }
    assert context.verify_mode is ssl.CERT_REQUIRED
    assert context.check_hostname
