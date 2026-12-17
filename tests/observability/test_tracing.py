import asyncio

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import Span
from opentelemetry.trace import NoOpTracer, ProxyTracerProvider, get_current_span

from tandemetry.observability.tracing import (
    MAX_ATTRIBUTE_LENGTH,
    context_from,
    links_from,
    open_tracer,
    otlp_traces_url,
)
from tandemetry.settings import ObservabilitySettings
from tests.fakes import RecordedSpans

MAX_LINKS = 3
TRACEPARENT = b"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


@pytest.mark.parametrize("endpoint", ["http://tempo:4318", "http://tempo:4318/"])
def test_traces_go_to_the_otlp_traces_path(endpoint: str) -> None:
    assert otlp_traces_url(endpoint) == "http://tempo:4318/v1/traces"


def test_the_trace_context_is_read_from_its_headers_only() -> None:
    context = context_from([("x-other", b"1"), ("traceparent", TRACEPARENT)])
    assert (
        get_current_span(context).get_span_context().trace_id == 0x0AF7651916CD43DD8448EB211C80319C
    )


def test_a_record_without_a_valid_trace_context_never_joins_the_current_trace() -> None:
    spans = RecordedSpans()
    with spans.tracer.start_as_current_span("current"):
        contexts = [
            context_from([]),
            context_from([("traceparent", b"broken")]),
            context_from([("traceparent", None)]),
        ]
    assert not any(get_current_span(context).get_span_context().is_valid for context in contexts)


def test_without_an_endpoint_the_tracer_is_a_no_op() -> None:
    async def opened() -> object:
        async with open_tracer(ObservabilitySettings(), "tandemetry-test", MAX_LINKS) as tracer:
            return tracer

    assert isinstance(asyncio.run(opened()), NoOpTracer)


def test_with_an_endpoint_spans_record_under_the_service_without_a_global_provider() -> None:
    settings = ObservabilitySettings.model_validate({"otlp_endpoint": "http://127.0.0.1:9"})

    async def started_span() -> Span:
        async with open_tracer(settings, "tandemetry-test", MAX_LINKS) as tracer:
            span = tracer.start_span(
                "unfinished",
                attributes={"github.event": "x" * 1000},
                links=links_from([("traceparent", TRACEPARENT)] for _ in range(MAX_LINKS + 1)),
            )
            assert isinstance(span, Span)
            return span

    span = asyncio.run(started_span())
    assert span.resource.attributes["service.name"] == "tandemetry-test"
    assert span.attributes is not None
    assert span.attributes["github.event"] == "x" * MAX_ATTRIBUTE_LENGTH
    assert len(span.links) == MAX_LINKS
    assert isinstance(trace.get_tracer_provider(), ProxyTracerProvider)


def test_only_records_with_a_valid_trace_context_are_linked() -> None:
    links = links_from([[("traceparent", TRACEPARENT)], [], [("traceparent", b"broken")]])
    assert [link.context.trace_id for link in links] == [0x0AF7651916CD43DD8448EB211C80319C]
