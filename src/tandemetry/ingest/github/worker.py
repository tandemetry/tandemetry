import logging
from collections.abc import Mapping
from datetime import datetime
from functools import partial
from time import perf_counter
from typing import NoReturn

from opentelemetry.trace import SpanKind, Tracer
from pydantic import ValidationError

from tandemetry.clock import Stopwatch
from tandemetry.events.dead_letters import DeadLetter, DeadLetterQueue, DeadLetterReason
from tandemetry.events.envelope import Event
from tandemetry.events.ports import BatchMetrics, BatchSource, EventPublisher, Record
from tandemetry.events.validation import describe
from tandemetry.ingest.github.normalizer import WebhookNormalizer
from tandemetry.ingest.github.ports import (
    GitHubNotFoundError,
    GitHubUnprocessableError,
    InvalidWebhookError,
)
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.retry import GitHubRetry
from tandemetry.observability.tracing import context_from, messaging_attributes, redacted_span

logger = logging.getLogger(__name__)

RECORD_FAILURES: Mapping[type[Exception], DeadLetterReason] = {
    InvalidWebhookError: DeadLetterReason.INVALID_WEBHOOK,
    GitHubNotFoundError: DeadLetterReason.NOT_FOUND,
    GitHubUnprocessableError: DeadLetterReason.UNPROCESSABLE,
}


def record_attributes(record: Record) -> dict[str, str | int]:
    """OpenTelemetry messaging attributes of processing one Kafka record."""
    return {
        **messaging_attributes(record.topic, "process"),
        "messaging.destination.partition.id": str(record.partition),
        "messaging.kafka.offset": record.offset,
    }


class NormalizerWorker:
    """Publishes the events of raw deliveries and the dead letters, then commits the batch."""

    def __init__(
        self,
        source: BatchSource,
        normalizer: WebhookNormalizer,
        publisher: EventPublisher,
        dead_letters: DeadLetterQueue,
        retry: GitHubRetry,
        metrics: BatchMetrics,
        tracer: Tracer,
        stopwatch: Stopwatch = perf_counter,
    ) -> None:
        self._source = source
        self._normalizer = normalizer
        self._publisher = publisher
        self._dead_letters = dead_letters
        self._retry = retry
        self._metrics = metrics
        self._tracer = tracer
        self._stopwatch = stopwatch

    async def run(self) -> NoReturn:
        while True:
            await self.run_once()

    async def run_once(self) -> int:
        """Normalize one batch; the number of events published."""
        records = await self._source.next_batch()
        if not records:
            return 0
        started = self._stopwatch()
        deadline = self._retry.deadline()
        published = 0
        rejected: list[DeadLetter] = []
        for record in records:
            with redacted_span(
                self._tracer,
                f"process {record.topic}",
                context=context_from(record.headers),
                kind=SpanKind.CONSUMER,
                attributes=record_attributes(record),
            ):
                normalized = await self._normalize(record, deadline)
                if isinstance(normalized, DeadLetter):
                    rejected.append(normalized)
                    continue
                for event in normalized:
                    await self._publisher.publish(event)
                    published += 1
        for letter in rejected:
            await self._dead_letters.put(letter)
        await self._source.commit()
        self._metrics.batch_done(len(records), len(rejected), self._stopwatch() - started)
        return published

    async def _normalize(self, record: Record, deadline: datetime) -> list[Event] | DeadLetter:
        position = f"{record.topic}[{record.partition}]@{record.offset}"
        try:
            raw = RawWebhook.model_validate_json(record.value)
        except ValidationError as error:
            problem = describe(error)
            logger.warning("invalid raw webhook at %s: %s", position, problem)
            return DeadLetter(record, DeadLetterReason.INVALID_RECORD, problem)
        try:
            with redacted_span(
                self._tracer,
                "normalize",
                attributes={"github.event": raw.event, "github.delivery": raw.delivery_id},
            ):
                return await self._retry.call(partial(self._normalizer.normalize, raw), deadline)
        except tuple(RECORD_FAILURES) as error:
            logger.warning("rejected delivery %s at %s: %s", raw.delivery_id, position, error)
            return DeadLetter(record, RECORD_FAILURES[type(error)], str(error))
