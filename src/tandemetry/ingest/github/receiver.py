from enum import StrEnum

from pydantic import ValidationError

from tandemetry.events.validation import describe
from tandemetry.ingest.github.mapper import WEBHOOK_MODELS
from tandemetry.ingest.github.ports import InvalidWebhookError, RawWebhookPublisher
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.replay import Claim, ReplayGuard
from tandemetry.ingest.github.signature import WebhookSignature
from tandemetry.ingest.github.webhooks import RepositoryWebhook


class InvalidSignatureError(Exception):
    """A delivery whose signature does not match the webhook secret."""


class Receipt(StrEnum):
    ACCEPTED = "accepted"
    IGNORED = "ignored"
    REPLAYED = "replayed"


class WebhookReceiver:
    """Accepts signed deliveries of supported events onto the raw stream, unchanged, once."""

    def __init__(
        self, signature: WebhookSignature, publisher: RawWebhookPublisher, replays: ReplayGuard
    ) -> None:
        self._signature = signature
        self._publisher = publisher
        self._replays = replays

    async def receive(
        self, event: str, delivery_id: str, signature: str | None, body: bytes
    ) -> Receipt:
        """Publish, ignore or refuse a replayed delivery; raises on a bad signature or body."""
        if not self._signature.matches(body, signature):
            raise InvalidSignatureError
        if event not in WEBHOOK_MODELS:
            return Receipt.IGNORED
        try:
            text = body.decode()
            repository = RepositoryWebhook.model_validate_json(text).repository
            raw = RawWebhook(delivery_id=delivery_id, event=event, repo_id=repository.id, body=text)
        except UnicodeDecodeError:
            raise InvalidWebhookError("body is not UTF-8") from None
        except ValidationError as error:
            raise InvalidWebhookError(describe(error)) from None
        claim = await self._replays.claim(body)
        if claim is Claim.REPLAY:
            return Receipt.REPLAYED
        try:
            await self._publisher.publish(raw)
        except BaseException:
            if claim is Claim.FIRST:
                await self._replays.release(body)
            raise
        return Receipt.ACCEPTED
