import argparse
import asyncio
import sys
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    ExitStack,
    contextmanager,
)

from aiokafka.errors import KafkaError
from clickhouse_connect.driver.exceptions import Error as ClickHouseError
from opentelemetry.trace import Tracer
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import SQLAlchemyError

from tandemetry.attribution.catalog import CatalogError
from tandemetry.events.dead_letters import DeadLetterQueue
from tandemetry.events.kafka import MissingTopicError
from tandemetry.events.ports import BatchSource, EventPublisher, LagMetrics, PublishMetrics
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.ingest.github.retry import GitHubStalledError
from tandemetry.metrics.rework import ReworkIgnoreError
from tandemetry.observability.prometheus import metrics_listener
from tandemetry.settings import (
    ClickHouseSettings,
    GitHubSettings,
    KafkaSettings,
    ObservabilitySettings,
    PostgresSettings,
)

PROG = "tandemetry"
FAILED_EXIT_CODE = 1
INTERRUPTED_EXIT_CODE = 130

PublisherFactory = Callable[
    [KafkaSettings, PublishMetrics, Tracer], AbstractAsyncContextManager[EventPublisher]
]
DeadLetterFactory = Callable[
    [KafkaSettings, PublishMetrics, Tracer], AbstractAsyncContextManager[DeadLetterQueue]
]
SourceFactory = Callable[[KafkaSettings, LagMetrics], AbstractAsyncContextManager[BatchSource]]
MetricsListenerFactory = Callable[
    [ObservabilitySettings, CollectorRegistry], AbstractContextManager[str | None]
]


class CommandError(Exception):
    """A command failure reported to the user as one line, without a traceback."""

    def __init__(self, message: str, exit_code: int = FAILED_EXIT_CODE) -> None:
        super().__init__(message)
        self.exit_code = exit_code


class Command(ABC):
    """A `tandemetry` subcommand."""

    help: str

    def configure(self, parser: argparse.ArgumentParser) -> None:
        """Declare the subcommand's own arguments."""
        return None

    @abstractmethod
    async def run(self, arguments: argparse.Namespace) -> None:
        """Run with the parsed command line."""


class MetricsExposingCommand(Command):
    """A long-running command that serves its process's metrics while it runs."""

    def __init__(
        self,
        command: Command,
        settings: ObservabilitySettings,
        registry: CollectorRegistry,
        open_listener: MetricsListenerFactory = metrics_listener,
    ) -> None:
        self.help = command.help
        self._command = command
        self._settings = settings
        self._registry = registry
        self._open_listener = open_listener

    def configure(self, parser: argparse.ArgumentParser) -> None:
        self._command.configure(parser)

    async def run(self, arguments: argparse.Namespace) -> None:
        with ExitStack() as stack:
            try:
                url = stack.enter_context(self._open_listener(self._settings, self._registry))
            except OSError as error:
                address = f"{self._settings.metrics_host}:{self._settings.metrics_port}"
                raise CommandError(f"metrics listener on {address}: {error}") from error
            if url is not None:
                print(f"metrics on {url}")
            await self._command.run(arguments)


@contextmanager
def reported_failures(
    *,
    kafka: KafkaSettings | None = None,
    clickhouse: ClickHouseSettings | None = None,
    github: GitHubSettings | None = None,
    postgres: PostgresSettings | None = None,
) -> Iterator[None]:
    """Turn invalid configuration and failures of the given services into a `CommandError`."""
    try:
        yield
    except (CatalogError, ReworkIgnoreError, MissingTopicError) as error:
        raise CommandError(str(error)) from error
    except KafkaError as error:
        if kafka is None:
            raise
        raise CommandError(f"Kafka at {kafka.bootstrap_servers}: {error}") from error
    except ClickHouseError as error:
        if clickhouse is None:
            raise
        raise CommandError(f"ClickHouse at {clickhouse.host}:{clickhouse.port}: {error}") from error
    except (GitHubApiError, GitHubStalledError) as error:
        if github is None:
            raise
        raise CommandError(f"GitHub API at {github.api_url}: {error}") from error
    except (SQLAlchemyError, OSError) as error:
        if postgres is None:
            raise
        summary = str(error).splitlines()[0]
        raise CommandError(f"PostgreSQL at {postgres.host}:{postgres.port}: {summary}") from error


class Cli:
    """The `tandemetry` command line: parses arguments and runs one subcommand."""

    def __init__(self, version: str, commands: Mapping[str, Command]) -> None:
        self._commands = commands
        self._parser = argparse.ArgumentParser(prog=PROG)
        self._parser.add_argument("--version", action="version", version=f"{PROG} {version}")
        subparsers = self._parser.add_subparsers(dest="command")
        for name, command in commands.items():
            command.configure(subparsers.add_parser(name, help=command.help))

    def run(self, argv: Sequence[str] | None = None) -> int:
        """The exit code of the command line `argv`."""
        try:
            arguments = self._parser.parse_args(argv)
        except SystemExit as exit_request:
            return exit_request.code if isinstance(exit_request.code, int) else 0
        if arguments.command is None:
            self._parser.print_help()
            return 0
        try:
            asyncio.run(self._commands[arguments.command].run(arguments))
        except CommandError as error:
            print(f"{PROG} {arguments.command}: {error}", file=sys.stderr)
            return error.exit_code
        except KeyboardInterrupt:
            return INTERRUPTED_EXIT_CODE
        return 0
