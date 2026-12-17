from fastapi import FastAPI
from fastapi.telemetry import TelemetryConfig
from opentelemetry.trace import Tracer

from tandemetry.api.metrics import MetricsAccess, metrics_router
from tandemetry.api.observability import AuditLog, HttpMetrics, RequestRecordingMiddleware
from tandemetry.api.rate_limit import RateLimits
from tandemetry.api.security import SecurityHeadersMiddleware
from tandemetry.api.webhooks import webhook_router
from tandemetry.ingest.github.receiver import WebhookReceiver

HEALTH_PATH = "/healthz"
NO_FRAMEWORK_TELEMETRY: TelemetryConfig = {
    "tracing": False,
    "metrics": False,
    "logs": False,
    "operation_spans": False,
    "auto_configure": False,
}


def create_app(
    receiver: WebhookReceiver,
    max_body_bytes: int,
    http_metrics: HttpMetrics,
    audit: AuditLog,
    limits: RateLimits,
    tracer: Tracer,
    metrics: MetricsAccess | None = None,
) -> FastAPI:
    """The HTTP API: GitHub webhook intake, a liveness probe and, given access, the metrics."""
    app = FastAPI(
        title="Tandemetry",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        telemetry=NO_FRAMEWORK_TELEMETRY,
    )
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(
        RequestRecordingMiddleware,
        metrics=http_metrics,
        audit=audit,
        unaudited_routes=frozenset((HEALTH_PATH,)),
    )
    app.state.receiver = receiver
    app.include_router(webhook_router(max_body_bytes, tracer))
    if metrics is not None:
        app.state.metrics = metrics
        app.include_router(metrics_router(limits))

    @app.get(HEALTH_PATH, include_in_schema=False)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app
