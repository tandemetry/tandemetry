import argparse
import asyncio
from collections.abc import Iterator
from contextlib import contextmanager

import pytest
from aiokafka.errors import KafkaConnectionError
from clickhouse_connect.driver.exceptions import DatabaseError
from prometheus_client import CollectorRegistry

from tandemetry.attribution.catalog import CatalogError
from tandemetry.cli.base import (
    Cli,
    Command,
    CommandError,
    MetricsExposingCommand,
    reported_failures,
)
from tandemetry.events.kafka import MissingTopicError
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.settings import (
    ClickHouseSettings,
    GitHubSettings,
    KafkaSettings,
    ObservabilitySettings,
)


class FakeCommand(Command):
    help = "do the thing"

    def __init__(self) -> None:
        self.runs = 0

    async def run(self, arguments: argparse.Namespace) -> None:
        self.runs += 1


@pytest.fixture
def command() -> FakeCommand:
    return FakeCommand()


@pytest.fixture
def cli(command: FakeCommand) -> Cli:
    return Cli("9.9.9", {"thing": command})


def test_version_flag_prints_name_and_version(cli: Cli, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.run(["--version"]) == 0
    assert capsys.readouterr().out.strip() == "tandemetry 9.9.9"


def test_unknown_flag_returns_non_zero(cli: Cli) -> None:
    assert cli.run(["--unknown"]) != 0


def test_subcommand_runs_its_command(cli: Cli, command: FakeCommand) -> None:
    assert cli.run(["thing"]) == 0
    assert command.runs == 1


def test_unknown_subcommand_returns_non_zero(cli: Cli, command: FakeCommand) -> None:
    assert cli.run(["other"]) != 0
    assert command.runs == 0


def test_no_subcommand_prints_help(cli: Cli, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.run([]) == 0
    assert "do the thing" in capsys.readouterr().out


class FailingCommand(Command):
    help = "always fails"

    async def run(self, arguments: argparse.Namespace) -> None:
        raise CommandError("service unreachable")


def test_command_error_is_reported_on_stderr_without_traceback(
    capsys: pytest.CaptureFixture[str],
) -> None:
    cli = Cli("9.9.9", {"fail": FailingCommand()})
    assert cli.run(["fail"]) == 1
    assert capsys.readouterr().err.strip() == "tandemetry fail: service unreachable"


class UnconfirmedCommand(Command):
    help = "fails with its own exit code"

    async def run(self, arguments: argparse.Namespace) -> None:
        raise CommandError("outcome unknown", exit_code=3)


def test_command_error_can_choose_the_exit_code() -> None:
    assert Cli("9.9.9", {"maybe": UnconfirmedCommand()}).run(["maybe"]) == 3


class InterruptedCommand(Command):
    help = "interrupted by the user"

    async def run(self, arguments: argparse.Namespace) -> None:
        raise KeyboardInterrupt


def test_interrupted_command_exits_with_130() -> None:
    cli = Cli("9.9.9", {"wait": InterruptedCommand()})
    assert cli.run(["wait"]) == 130


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (KafkaConnectionError("down"), "Kafka at broker:9092: "),
        (DatabaseError("down"), "ClickHouse at ch:8123: down"),
        (GitHubApiError("HTTP 401"), "GitHub API at https://api.github.com: HTTP 401"),
        (CatalogError("invalid signatures catalog x.yaml"), "invalid signatures catalog x.yaml"),
        (MissingTopicError("Kafka topic raw.github does not exist"), "^Kafka topic raw.github"),
    ],
)
def test_failures_of_configured_services_become_one_line(failure: Exception, message: str) -> None:
    with (
        pytest.raises(CommandError, match=message),
        reported_failures(
            kafka=KafkaSettings(bootstrap_servers="broker:9092"),
            clickhouse=ClickHouseSettings(host="ch"),
            github=GitHubSettings(),
        ),
    ):
        raise failure


def test_failures_of_services_not_given_pass_through() -> None:
    with pytest.raises(KafkaConnectionError), reported_failures(clickhouse=ClickHouseSettings()):
        raise KafkaConnectionError("down")


def test_reported_failures_work_around_async_code() -> None:
    async def fail() -> None:
        with reported_failures(github=GitHubSettings()):
            await asyncio.sleep(0)
            raise GitHubApiError("HTTP 500")

    with pytest.raises(CommandError, match="HTTP 500"):
        asyncio.run(fail())


METRICS = ObservabilitySettings(metrics_port=9464)
METRICS_URL = "http://127.0.0.1:9464/metrics"


class FakeListener:
    def __init__(self, url: str | None = METRICS_URL, error: OSError | None = None) -> None:
        self._url = url
        self._error = error
        self.open = False

    @contextmanager
    def __call__(
        self, settings: ObservabilitySettings, registry: CollectorRegistry
    ) -> Iterator[str | None]:
        if self._error is not None:
            raise self._error
        self.open = True
        try:
            yield self._url
        finally:
            self.open = False


class ListenerProbe(Command):
    help = "probe the listener"

    def __init__(self, listener: FakeListener, failure: BaseException | None = None) -> None:
        self._listener = listener
        self._failure = failure
        self.saw_open = False

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--probe")

    async def run(self, arguments: argparse.Namespace) -> None:
        self.saw_open = self._listener.open
        if self._failure is not None:
            raise self._failure


def exposing(probe: ListenerProbe, listener: FakeListener) -> MetricsExposingCommand:
    return MetricsExposingCommand(probe, METRICS, CollectorRegistry(), listener)


def test_metrics_are_served_while_the_command_runs(capsys: pytest.CaptureFixture[str]) -> None:
    listener = FakeListener()
    probe = ListenerProbe(listener)
    asyncio.run(exposing(probe, listener).run(argparse.Namespace()))
    assert (probe.saw_open, listener.open) == (True, False)
    assert capsys.readouterr().out.strip() == f"metrics on {METRICS_URL}"


@pytest.mark.parametrize("failure", [RuntimeError("boom"), KeyboardInterrupt()])
def test_the_listener_closes_when_the_command_stops(failure: BaseException) -> None:
    listener = FakeListener()
    with pytest.raises(type(failure)):
        asyncio.run(exposing(ListenerProbe(listener, failure), listener).run(argparse.Namespace()))
    assert listener.open is False


def test_without_a_port_nothing_is_announced(capsys: pytest.CaptureFixture[str]) -> None:
    listener = FakeListener(url=None)
    asyncio.run(exposing(ListenerProbe(listener), listener).run(argparse.Namespace()))
    assert capsys.readouterr().out == ""


def test_a_taken_port_is_one_command_error() -> None:
    listener = FakeListener(error=OSError(48, "Address already in use"))
    with pytest.raises(CommandError, match=r"metrics listener on 127\.0\.0\.1:9464: .*in use"):
        asyncio.run(exposing(ListenerProbe(listener), listener).run(argparse.Namespace()))


def test_the_wrapped_command_keeps_its_help_and_arguments() -> None:
    probe = ListenerProbe(FakeListener())
    parser = argparse.ArgumentParser()
    command = exposing(probe, FakeListener())
    command.configure(parser)
    assert command.help == "probe the listener"
    assert parser.parse_args(["--probe", "x"]).probe == "x"
