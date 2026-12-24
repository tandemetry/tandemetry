import logging
import sys
from functools import partial
from importlib.metadata import version

from prometheus_client import CollectorRegistry
from pydantic import ValidationError

from tandemetry.cli.api_keys import ApiKeysCommand
from tandemetry.cli.base import PROG, Cli, Command, MetricsExposingCommand
from tandemetry.cli.dead_letters import ReplayDeadLettersCommand
from tandemetry.cli.github import BackfillCommand, NormalizeCommand
from tandemetry.cli.report import ReportCommand
from tandemetry.cli.serve import ServeCommand
from tandemetry.cli.streams import (
    AttributeCommand,
    ConsumeCommand,
    MigrateCommand,
    PublishSampleCommand,
)
from tandemetry.observability.logs import AUDIT_LOGGER, LoggingAuditLog, configure_logging
from tandemetry.observability.prometheus import PrometheusMetrics
from tandemetry.observability.tracing import TracerFactory, open_tracer
from tandemetry.settings import Settings, describe_settings_errors

ALEMBIC_LOGGER = "alembic"


def commands(settings: Settings) -> dict[str, Command]:
    """Every subcommand, wired to the configured services and one metrics registry."""
    registry = CollectorRegistry()
    metrics = PrometheusMetrics(registry)

    def exposing(command: Command) -> Command:
        return MetricsExposingCommand(command, settings.observability, registry)

    def tracing_as(command: str) -> TracerFactory:
        return partial(
            open_tracer,
            settings.observability,
            f"{PROG}-{command}",
            settings.kafka.max_batch_records,
        )

    return {
        "migrate": MigrateCommand(
            settings.clickhouse, settings.rework, settings.retention, settings.postgres
        ),
        "api-keys": ApiKeysCommand(settings.postgres),
        "publish-sample": PublishSampleCommand(settings.kafka, metrics),
        "consume": exposing(
            ConsumeCommand(settings.kafka, settings.clickhouse, metrics, tracing_as("consume"))
        ),
        "attribute": exposing(
            AttributeCommand(
                settings.kafka,
                settings.clickhouse,
                settings.attribution,
                metrics,
                tracing_as("attribute"),
            )
        ),
        "serve": exposing(
            ServeCommand(
                settings.api,
                settings.github,
                settings.kafka,
                settings.clickhouse,
                settings.postgres,
                settings.redis,
                metrics,
                LoggingAuditLog(logging.getLogger(AUDIT_LOGGER)),
                tracing_as("serve"),
            )
        ),
        "normalize": exposing(
            NormalizeCommand(settings.kafka, settings.github, metrics, tracing_as("normalize"))
        ),
        "backfill": BackfillCommand(settings.kafka, settings.github, metrics),
        "replay-dead-letters": ReplayDeadLettersCommand(settings.kafka, metrics),
        "report": ReportCommand(settings.report),
    }


def main() -> None:
    try:
        settings = Settings()
    except ValidationError as error:
        for line in describe_settings_errors(error):
            print(f"{PROG}: {line}", file=sys.stderr)
        raise SystemExit(1) from None
    configure_logging(logging.getLogger(), sys.stderr)
    logging.getLogger(ALEMBIC_LOGGER).setLevel(logging.WARNING)
    raise SystemExit(Cli(version(PROG), commands(settings)).run())
