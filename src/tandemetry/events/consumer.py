import logging
from time import perf_counter
from typing import NoReturn

from opentelemetry.trace import SpanKind, Tracer
from pydantic import ValidationError

from tandemetry.clock import Stopwatch
from tandemetry.events.dead_letters import DeadLetter, DeadLetterQueue, DeadLetterReason
from tandemetry.events.envelope import Event
from tandemetry.events.ports import BatchMetrics, BatchSource, EventSink, Record
from tandemetry.events.validation import describe
from tandemetry.observability.tracing import links_from, messaging_attributes, redacted_span

logger = logging.getLogger(__name__)


REJECTED_RECORDS_ATTRIBUTE = "tandemetry.batch.rejected_count"


class EventConsumer:
    """Moves events to a sink and invalid records to dead letters, then commits the batch."""

    def __init__(
        self,
        source: BatchSource,
        sink: EventSink,
        dead_letters: DeadLetterQueue,
        metrics: BatchMetrics,
        tracer: Tracer,
        stopwatch: Stopwatch = perf_counter,
    ) -> None:
        self._source = source
        self._sink = sink
        self._dead_letters = dead_letters
        self._metrics = metrics
        self._tracer = tracer
        self._stopwatch = stopwatch

    async def run(self) -> NoReturn:
        while True:
            await self.run_once()

    async def run_once(self) -> int:
        """Move one batch; the number of valid events written."""
        records = await self._source.next_batch()
        if not records:
            return 0
        started = self._stopwatch()
        topic = records[0].topic
        with redacted_span(
            self._tracer,
            f"process {topic}",
            kind=SpanKind.CONSUMER,
            attributes={
                **messaging_attributes(topic, "process"),
                "messaging.batch.message_count": len(records),
            },
            links=links_from(record.headers for record in records),
        ) as span:
            decoded = [self._decode(record) for record in records]
            events = [event for event in decoded if isinstance(event, Event)]
            rejected = [letter for letter in decoded if isinstance(letter, DeadLetter)]
            span.set_attribute(REJECTED_RECORDS_ATTRIBUTE, len(rejected))
            with redacted_span(self._tracer, "write"):
                await self._sink.write(events)
            for letter in rejected:
                await self._dead_letters.put(letter)
            await self._source.commit()
        self._metrics.batch_done(len(records), len(rejected), self._stopwatch() - started)
        return len(events)

    @staticmethod
    def _decode(record: Record) -> Event | DeadLetter:
        try:
            return Event.model_validate_json(record.value)
        except ValidationError as error:
            problem = describe(error)
            logger.warning(
                "invalid event at %s[%d]@%d: %s",
                record.topic,
                record.partition,
                record.offset,
                problem,
            )
            return DeadLetter(record, DeadLetterReason.INVALID_RECORD, problem)
