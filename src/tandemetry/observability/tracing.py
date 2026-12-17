import asyncio
from collections.abc import AsyncIterator, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager

from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import SpanLimits, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import (
    Link,
    NoOpTracer,
    Span,
    SpanKind,
    StatusCode,
    Tracer,
    get_current_span,
)
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from tandemetry.settings import ObservabilitySettings

TRACER_NAME = "tandemetry"
OTLP_TRACES_PATH = "v1/traces"
TRACE_CONTEXT = TraceContextTextMapPropagator()
MAX_ATTRIBUTE_LENGTH = 256

KafkaHeaders = Iterable[tuple[str, bytes | None]]
TracerFactory = Callable[[], AbstractAsyncContextManager[Tracer]]


def trace_headers() -> list[tuple[str, bytes]]:
    """The W3C trace context of the current span as Kafka record headers; none without a span."""
    carrier: dict[str, str] = {}
    TRACE_CONTEXT.inject(carrier)
    return [(name, value.encode()) for name, value in carrier.items()]


def messaging_attributes(topic: str, operation: str) -> dict[str, str]:
    """OpenTelemetry messaging attributes of a Kafka operation on `topic`."""
    return {
        "messaging.system": "kafka",
        "messaging.destination.name": topic,
        "messaging.operation.type": operation,
    }


def context_from(headers: KafkaHeaders) -> Context:
    """The trace context carried in Kafka record headers; an empty one when absent or invalid."""
    carrier = {name: value.decode("latin-1") for name, value in headers if isinstance(value, bytes)}
    return TRACE_CONTEXT.extract(carrier)


def links_from(records: Iterable[KafkaHeaders]) -> list[Link]:
    """A link to the trace of every record whose headers carry a valid trace context."""
    contexts = (get_current_span(context_from(headers)).get_span_context() for headers in records)
    return [Link(context) for context in contexts if context.is_valid]


@contextmanager
def redacted_span(
    tracer: Tracer,
    name: str,
    *,
    kind: SpanKind = SpanKind.INTERNAL,
    context: Context | None = None,
    attributes: Mapping[str, str | int] | None = None,
    links: Sequence[Link] = (),
) -> Iterator[Span]:
    """A current span that marks a failure by its exception type, never its message or stack."""
    with tracer.start_as_current_span(
        name,
        context=context,
        kind=kind,
        attributes=attributes,
        links=links,
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        try:
            yield span
        except Exception as error:
            span.set_status(StatusCode.ERROR)
            span.set_attribute("error.type", type(error).__qualname__)
            raise


def otlp_traces_url(endpoint: str) -> str:
    """The OTLP/HTTP traces URL under a collector's base URL."""
    return f"{endpoint.rstrip('/')}/{OTLP_TRACES_PATH}"


@asynccontextmanager
async def open_tracer(
    settings: ObservabilitySettings, service: str, max_links: int
) -> AsyncIterator[Tracer]:
    """A tracer exporting to the configured OTLP endpoint, or a no-op one without an endpoint."""
    if settings.otlp_endpoint is None:
        yield NoOpTracer()
        return
    provider = TracerProvider(
        resource=Resource.create({SERVICE_NAME: service}),
        span_limits=SpanLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH, max_links=max_links),
        shutdown_on_exit=False,
    )
    exporter = OTLPSpanExporter(endpoint=otlp_traces_url(str(settings.otlp_endpoint)))
    provider.add_span_processor(BatchSpanProcessor(exporter))
    try:
        yield provider.get_tracer(TRACER_NAME)
    finally:
        await asyncio.to_thread(provider.shutdown)
