import sys
from importlib.metadata import version

from pydantic import ValidationError

from tandemetry.cli.base import PROG, Cli, Command
from tandemetry.cli.github import BackfillCommand, NormalizeCommand
from tandemetry.cli.serve import ServeCommand
from tandemetry.cli.streams import (
    AttributeCommand,
    ConsumeCommand,
    MigrateCommand,
    PublishSampleCommand,
)
from tandemetry.settings import Settings, describe_settings_errors


def commands(settings: Settings) -> dict[str, Command]:
    """Every subcommand, wired to the configured services."""
    return {
        "migrate": MigrateCommand(settings.clickhouse, settings.rework),
        "publish-sample": PublishSampleCommand(settings.kafka),
        "consume": ConsumeCommand(settings.kafka, settings.clickhouse),
        "attribute": AttributeCommand(settings.kafka, settings.clickhouse, settings.attribution),
        "serve": ServeCommand(settings.api, settings.github, settings.kafka, settings.clickhouse),
        "normalize": NormalizeCommand(settings.kafka, settings.github),
        "backfill": BackfillCommand(settings.kafka, settings.github),
    }


def main() -> None:
    try:
        settings = Settings()
    except ValidationError as error:
        for line in describe_settings_errors(error):
            print(f"{PROG}: {line}", file=sys.stderr)
        raise SystemExit(1) from None
    raise SystemExit(Cli(version(PROG), commands(settings)).run())
