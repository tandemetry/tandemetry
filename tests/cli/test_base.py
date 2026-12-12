import argparse
import asyncio

import pytest
from aiokafka.errors import KafkaConnectionError
from clickhouse_connect.driver.exceptions import DatabaseError

from tandemetry.attribution.catalog import CatalogError
from tandemetry.cli.base import Cli, Command, CommandError, reported_failures
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.settings import ClickHouseSettings, GitHubSettings, KafkaSettings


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
