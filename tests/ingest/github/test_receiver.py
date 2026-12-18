import asyncio
import hashlib
import hmac
import json
from datetime import UTC, datetime
from typing import Any

import pytest
from aiokafka.errors import KafkaConnectionError

from tandemetry.ingest.github.ports import DeliveryLedgerUnavailableError, InvalidWebhookError
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.receiver import InvalidSignatureError, Receipt, WebhookReceiver
from tandemetry.ingest.github.replay import body_digest
from tests.fakes import FakeDeliveryLedger, FakeMetrics, FakeRawPublisher, webhook_receiver

WEBHOOK_KEY = "receiver-test-key"
DELIVERY_ID = "72d3162e-cc78-11e3-81ab-4c9367dc0958"


def sign(body: bytes) -> str:
    return "sha256=" + hmac.new(WEBHOOK_KEY.encode(), body, hashlib.sha256).hexdigest()


@pytest.fixture
def publisher() -> FakeRawPublisher:
    return FakeRawPublisher()


@pytest.fixture
def receiver(publisher: FakeRawPublisher) -> WebhookReceiver:
    return webhook_receiver(WEBHOOK_KEY, publisher)


def receive(receiver: WebhookReceiver, event: str, body: bytes, signature: str | None) -> Receipt:
    return asyncio.run(receiver.receive(event, DELIVERY_ID, signature, body))


def test_signed_supported_delivery_is_published_unchanged(
    receiver: WebhookReceiver, publisher: FakeRawPublisher, pull_request_payload: dict[str, Any]
) -> None:
    body = json.dumps(pull_request_payload).encode()
    assert receive(receiver, "pull_request", body, sign(body)) is Receipt.ACCEPTED
    assert publisher.published == [
        RawWebhook(
            delivery_id=DELIVERY_ID, event="pull_request", repo_id=1296269, body=body.decode()
        )
    ]


@pytest.mark.parametrize("signature", [None, "sha256=" + "0" * 64])
def test_unsigned_or_forged_delivery_is_rejected_before_parsing(
    receiver: WebhookReceiver, publisher: FakeRawPublisher, signature: str | None
) -> None:
    with pytest.raises(InvalidSignatureError):
        receive(receiver, "pull_request", b"not json", signature)
    assert publisher.published == []


def test_push_delivery_is_accepted(
    receiver: WebhookReceiver, publisher: FakeRawPublisher, push_payload: dict[str, Any]
) -> None:
    body = json.dumps(push_payload).encode()
    assert receive(receiver, "push", body, sign(body)) is Receipt.ACCEPTED
    assert [raw.event for raw in publisher.published] == ["push"]


def test_unsupported_event_is_ignored(
    receiver: WebhookReceiver, publisher: FakeRawPublisher, ping_payload: dict[str, Any]
) -> None:
    body = json.dumps(ping_payload).encode()
    assert receive(receiver, "ping", body, sign(body)) is Receipt.IGNORED
    assert publisher.published == []


@pytest.mark.parametrize("body", [b"not json", b'{"action": "opened"}', b"\xff\xfe"])
def test_signed_malformed_delivery_is_invalid(
    receiver: WebhookReceiver, publisher: FakeRawPublisher, body: bytes
) -> None:
    with pytest.raises(InvalidWebhookError):
        receive(receiver, "pull_request", body, sign(body))
    assert publisher.published == []


def signed_receive(receiver: WebhookReceiver, body: bytes) -> Receipt:
    return receive(receiver, "push", body, sign(body))


def test_the_same_body_again_is_a_replay_and_not_published(
    push_payload: dict[str, Any],
) -> None:
    publisher, metrics = FakeRawPublisher(), FakeMetrics()
    receiver = webhook_receiver(WEBHOOK_KEY, publisher, metrics=metrics)
    body = json.dumps(push_payload).encode()
    assert [signed_receive(receiver, body) for _ in range(2)] == [
        Receipt.ACCEPTED,
        Receipt.REPLAYED,
    ]
    assert len(publisher.published) == 1
    assert metrics.webhook_replays == 1


def test_an_invalid_body_is_never_recorded() -> None:
    ledger = FakeDeliveryLedger()
    receiver = webhook_receiver(WEBHOOK_KEY, FakeRawPublisher(), ledger)
    with pytest.raises(InvalidWebhookError):
        signed_receive(receiver, b"not json")
    assert ledger.received == {}


def test_a_failed_publish_releases_the_body_for_the_retry(push_payload: dict[str, Any]) -> None:
    ledger = FakeDeliveryLedger()
    failing = webhook_receiver(WEBHOOK_KEY, FakeRawPublisher(KafkaConnectionError()), ledger)
    publisher = FakeRawPublisher()
    working = webhook_receiver(WEBHOOK_KEY, publisher, ledger)
    body = json.dumps(push_payload).encode()
    with pytest.raises(KafkaConnectionError):
        signed_receive(failing, body)
    assert signed_receive(working, body) is Receipt.ACCEPTED
    assert len(publisher.published) == 1


def test_without_a_ledger_deliveries_are_published_unchecked(
    push_payload: dict[str, Any],
) -> None:
    publisher, metrics = FakeRawPublisher(), FakeMetrics()
    ledger = FakeDeliveryLedger(DeliveryLedgerUnavailableError("down"))
    receiver = webhook_receiver(WEBHOOK_KEY, publisher, ledger, metrics)
    body = json.dumps(push_payload).encode()
    assert [signed_receive(receiver, body) for _ in range(2)] == [Receipt.ACCEPTED] * 2
    assert len(publisher.published) == 2
    assert metrics.webhook_ledger_failures == 2


class ClaimFailingLedger(FakeDeliveryLedger):
    async def claim(self, digest: bytes, at: datetime, seen_after: datetime) -> bool:
        raise DeliveryLedgerUnavailableError("down")


def test_an_unchecked_failed_publish_keeps_the_earlier_receipt(
    push_payload: dict[str, Any],
) -> None:
    ledger = ClaimFailingLedger()
    body = json.dumps(push_payload).encode()
    ledger.received = {body_digest(body): datetime(2026, 12, 18, tzinfo=UTC)}
    receiver = webhook_receiver(WEBHOOK_KEY, FakeRawPublisher(KafkaConnectionError()), ledger)
    with pytest.raises(KafkaConnectionError):
        signed_receive(receiver, body)
    assert list(ledger.received) == [body_digest(body)]


class CancelledPublisher(FakeRawPublisher):
    async def publish(self, webhook: RawWebhook) -> None:
        raise asyncio.CancelledError


def test_a_cancelled_publish_releases_the_body_for_the_retry(push_payload: dict[str, Any]) -> None:
    ledger = FakeDeliveryLedger()
    body = json.dumps(push_payload).encode()
    with pytest.raises(asyncio.CancelledError):
        signed_receive(webhook_receiver(WEBHOOK_KEY, CancelledPublisher(), ledger), body)
    assert ledger.received == {}
