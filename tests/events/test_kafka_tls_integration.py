import asyncio

import pytest
from aiokafka.errors import KafkaConnectionError
from opentelemetry.trace import NoOpTracer
from pydantic import SecretStr

from tandemetry.events.envelope import Event
from tandemetry.events.kafka import kafka_batch_source, kafka_event_publisher, require_topic
from tandemetry.settings import KafkaSettings
from tests.fakes import FakeMetrics
from tests.tls_certificates import TlsFiles

pytestmark = pytest.mark.integration

CONSUME_TIMEOUT_SECONDS = 30


async def round_trip(settings: KafkaSettings, event: Event) -> bytes:
    async with kafka_event_publisher(settings, FakeMetrics(), NoOpTracer()) as publisher:
        await publisher.publish(event)
    async with kafka_batch_source(settings, FakeMetrics()) as source:
        async with asyncio.timeout(CONSUME_TIMEOUT_SECONDS):
            while not (batch := await source.next_batch()):
                pass
    (record,) = batch
    return record.value


def test_events_round_trip_over_sasl_ssl_with_scram(
    kafka_tls_settings: KafkaSettings, event: Event
) -> None:
    value = asyncio.run(round_trip(kafka_tls_settings, event))
    assert Event.model_validate_json(value).event_id == event.event_id


def test_a_wrong_scram_password_is_refused(kafka_tls_settings: KafkaSettings) -> None:
    wrong = kafka_tls_settings.model_copy(update={"sasl_password": SecretStr("wrong")})
    with pytest.raises(KafkaConnectionError):
        asyncio.run(require_topic(wrong, wrong.events_topic))


def test_a_broker_certificate_from_another_ca_is_refused(
    kafka_tls_settings: KafkaSettings, tls_files: TlsFiles
) -> None:
    foreign = kafka_tls_settings.model_copy(update={"ca_file": tls_files.foreign_ca})
    with pytest.raises(KafkaConnectionError):
        asyncio.run(require_topic(foreign, foreign.events_topic))
