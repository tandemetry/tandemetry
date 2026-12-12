import argparse
import asyncio
import re
import socket
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr

from tandemetry.attribution.catalog import CatalogError, SignatureCatalogLoader
from tandemetry.attribution.engine import AttributionEngine
from tandemetry.cli import (
    AttributeCommand,
    BackfillCommand,
    Cli,
    Command,
    CommandError,
    ConsumeCommand,
    MetricsReaderFactory,
    MigrateCommand,
    NormalizeCommand,
    PackageVersionProvider,
    PublishSampleCommand,
    ServeCommand,
    configured_catalogs,
    configured_rework_ignores,
)
from tandemetry.events.envelope import Event
from tandemetry.events.ports import Record
from tandemetry.events.sample import SAMPLE_EVENT
from tandemetry.ingest.github.ports import GitHubApiError
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.rest import PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.webhooks import (
    CheckRunData,
    PullRequestData,
    Repository,
    ReviewData,
)
from tandemetry.metrics.report import CohortWeek, WeekRange
from tandemetry.settings import (
    ApiSettings,
    AttributionSettings,
    ClickHouseSettings,
    GitHubSettings,
    KafkaSettings,
    ReworkSettings,
    Settings,
)

NO_ARGUMENTS = argparse.Namespace()


class FakeVersionProvider:
    def get(self) -> str:
        return "9.9.9"


class FakeCommand(Command):
    help = "do the thing"

    def __init__(self) -> None:
        self.runs = 0

    async def run(self, arguments: argparse.Namespace) -> None:
        self.runs += 1


@pytest.fixture
def unused_tcp_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


@pytest.fixture
def command() -> FakeCommand:
    return FakeCommand()


@pytest.fixture
def cli(command: FakeCommand) -> Cli:
    return Cli(FakeVersionProvider(), Settings(), {"thing": command})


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
    cli = Cli(FakeVersionProvider(), Settings(), {"fail": FailingCommand()})
    assert cli.run(["fail"]) == 1
    assert capsys.readouterr().err.strip() == "tandemetry fail: service unreachable"


def test_migrate_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    settings = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(MigrateCommand(settings, ReworkSettings()).run(NO_ARGUMENTS))
    assert "secret" not in str(error.value)


def test_migrate_reports_an_invalid_rework_ignore_list(
    tmp_path: Path, unused_tcp_port: int
) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: ['[ab].lock']", encoding="utf-8")
    settings = ClickHouseSettings(port=unused_tcp_port)
    command = MigrateCommand(settings, ReworkSettings(custom_ignored_paths=custom))
    with pytest.raises(CommandError, match="invalid rework ignore list"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_custom_rework_ignores_extend_the_built_in_list(tmp_path: Path) -> None:
    custom = tmp_path / "ignored.yaml"
    custom.write_text("paths: [uv.lock, 'gen/**']", encoding="utf-8")
    ignores = configured_rework_ignores(ReworkSettings(custom_ignored_paths=custom))
    assert ignores.paths.count("uv.lock") == 1
    assert ignores.paths[-1] == "gen/**"


class FakePublisher:
    def __init__(self) -> None:
        self.published: list[Event] = []

    async def publish(self, event: Event) -> None:
        self.published.append(event)


def test_publish_sample_publishes_the_sample_event(capsys: pytest.CaptureFixture[str]) -> None:
    publisher = FakePublisher()

    @asynccontextmanager
    async def open_publisher(settings: KafkaSettings) -> AsyncIterator[FakePublisher]:
        yield publisher

    asyncio.run(PublishSampleCommand(KafkaSettings(), open_publisher).run(NO_ARGUMENTS))

    assert publisher.published == [SAMPLE_EVENT]
    assert capsys.readouterr().out.strip() == (
        f"published {SAMPLE_EVENT.event_id} to events.normalized"
    )


def test_sample_event_id_is_stable() -> None:
    assert SAMPLE_EVENT.event_id == UUID("f9976cac-b4f9-5486-9348-4aa78a1ffc73")


def test_publish_sample_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    settings = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(PublishSampleCommand(settings).run(NO_ARGUMENTS))


class InterruptedCommand(Command):
    help = "interrupted by the user"

    async def run(self, arguments: argparse.Namespace) -> None:
        raise KeyboardInterrupt


def test_interrupted_command_exits_with_130() -> None:
    cli = Cli(FakeVersionProvider(), Settings(), {"wait": InterruptedCommand()})
    assert cli.run(["wait"]) == 130


class NullSink:
    async def write(self, events: Sequence[Event]) -> None:
        return None


@asynccontextmanager
async def open_null_sink(settings: ClickHouseSettings) -> AsyncIterator[NullSink]:
    yield NullSink()


def test_consume_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    clickhouse = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(ConsumeCommand(KafkaSettings(), clickhouse).run(NO_ARGUMENTS))
    assert "secret" not in str(error.value)


def test_consume_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    command = ConsumeCommand(kafka, ClickHouseSettings(), open_sink=open_null_sink)
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


CUSTOM_CATALOG = """
agents:
  - name: Agent
    signals:
      - {kind: bot_account, value: "agent[bot]", confidence: high}
"""


def test_only_the_builtin_catalog_is_configured_by_default() -> None:
    assert configured_catalogs(AttributionSettings()) == (SignatureCatalogLoader().load(),)


def test_custom_catalog_follows_the_builtin_one(tmp_path: Path) -> None:
    path = tmp_path / "custom.yaml"
    path.write_text(CUSTOM_CATALOG, encoding="utf-8")

    builtin, custom = configured_catalogs(AttributionSettings(custom_catalog=path))

    assert builtin == SignatureCatalogLoader().load()
    assert custom.agents[0].name == "Agent"


def test_invalid_custom_catalog_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "custom.yaml"
    path.write_text("agents: []", encoding="utf-8")

    with pytest.raises(CatalogError):
        configured_catalogs(AttributionSettings(custom_catalog=path))


@asynccontextmanager
async def open_null_attributor(
    settings: ClickHouseSettings, engine: AttributionEngine
) -> AsyncIterator[NullSink]:
    yield NullSink()


def test_attribute_reports_an_invalid_custom_catalog_in_one_line(tmp_path: Path) -> None:
    path = tmp_path / "custom.yaml"
    path.write_text("agents: []", encoding="utf-8")
    attribution = AttributionSettings(custom_catalog=path)
    command = AttributeCommand(KafkaSettings(), ClickHouseSettings(), attribution)
    with pytest.raises(CommandError, match=f"invalid signatures catalog {path}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_attribute_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    clickhouse = ClickHouseSettings(port=unused_tcp_port, password=SecretStr("secret"))
    command = AttributeCommand(KafkaSettings(), clickhouse, AttributionSettings())
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}") as error:
        asyncio.run(command.run(NO_ARGUMENTS))
    assert "secret" not in str(error.value)


def test_attribute_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    command = AttributeCommand(
        kafka, ClickHouseSettings(), AttributionSettings(), open_attributor=open_null_attributor
    )
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_package_version_provider_reads_installed_metadata() -> None:
    assert PackageVersionProvider().get()


GITHUB = GitHubSettings(
    webhook_secret=SecretStr("hook-key"),
    client_id="Iv1.client",
    private_key=SecretStr("pem"),
)


class FakeRawPublisher:
    async def publish(self, webhook: RawWebhook) -> None:
        return None


@asynccontextmanager
async def open_fake_raw_publisher(settings: KafkaSettings) -> AsyncIterator[FakeRawPublisher]:
    yield FakeRawPublisher()


METRICS_TOKEN = SecretStr("t" * 32)
COHORTS_PATH = "/api/v1/metrics/cohorts"


class FakeMetricsReader:
    async def cohort_weeks(self, weeks: WeekRange) -> Sequence[CohortWeek]:
        return []


@asynccontextmanager
async def open_fake_metrics_reader(
    settings: ClickHouseSettings,
) -> AsyncIterator[FakeMetricsReader]:
    yield FakeMetricsReader()


@asynccontextmanager
async def open_no_metrics_reader(settings: ClickHouseSettings) -> AsyncIterator[FakeMetricsReader]:
    raise AssertionError("the metrics reader must not be opened")
    yield FakeMetricsReader()


def served_app(api: ApiSettings, open_reader: MetricsReaderFactory) -> tuple[FastAPI, ApiSettings]:
    served: list[tuple[FastAPI, ApiSettings]] = []

    async def serve(app: FastAPI, settings: ApiSettings) -> None:
        served.append((app, settings))

    command = ServeCommand(
        api,
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(),
        open_publisher=open_fake_raw_publisher,
        open_metrics_reader=open_reader,
        serve=serve,
    )
    asyncio.run(command.run(NO_ARGUMENTS))
    [result] = served
    return result


def cohorts_status(app: FastAPI) -> int:
    status: int = TestClient(app).get(COHORTS_PATH).status_code
    return status


def test_serve_requires_the_webhook_secret() -> None:
    command = ServeCommand(ApiSettings(), GitHubSettings(), KafkaSettings(), ClickHouseSettings())
    with pytest.raises(CommandError, match="TANDEMETRY_GITHUB__WEBHOOK_SECRET"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_without_a_token_serves_only_webhooks(capsys: pytest.CaptureFixture[str]) -> None:
    api = ApiSettings(port=8123)
    app, settings = served_app(api, open_no_metrics_reader)
    assert settings == api
    assert cohorts_status(app) == 404
    assert "metrics API off" in capsys.readouterr().out


def test_serve_with_a_token_serves_metrics() -> None:
    app, _ = served_app(ApiSettings(metrics_token=METRICS_TOKEN), open_fake_metrics_reader)
    assert cohorts_status(app) == 401


def test_serve_rejects_a_short_metrics_token() -> None:
    api = ApiSettings(metrics_token=SecretStr("short"))
    command = ServeCommand(api, GITHUB, KafkaSettings(), ClickHouseSettings())
    with pytest.raises(CommandError, match="TANDEMETRY_API__METRICS_TOKEN needs 32"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_serve_reports_unreachable_kafka(unused_tcp_port: int) -> None:
    kafka = KafkaSettings(bootstrap_servers=f"localhost:{unused_tcp_port}")
    with pytest.raises(CommandError, match=f"Kafka at localhost:{unused_tcp_port}"):
        asyncio.run(
            ServeCommand(ApiSettings(), GITHUB, kafka, ClickHouseSettings()).run(NO_ARGUMENTS)
        )


def test_serve_with_a_token_reports_unreachable_clickhouse(unused_tcp_port: int) -> None:
    command = ServeCommand(
        ApiSettings(metrics_token=METRICS_TOKEN),
        GITHUB,
        KafkaSettings(),
        ClickHouseSettings(port=unused_tcp_port),
        open_publisher=open_fake_raw_publisher,
    )
    with pytest.raises(CommandError, match=f"ClickHouse at localhost:{unused_tcp_port}"):
        asyncio.run(command.run(NO_ARGUMENTS))


def test_normalize_requires_app_credentials() -> None:
    command = NormalizeCommand(KafkaSettings(), GitHubSettings())
    with pytest.raises(CommandError, match="TANDEMETRY_GITHUB__CLIENT_ID"):
        asyncio.run(command.run(NO_ARGUMENTS))


class FailingGitHubApi:
    async def pull_request_files(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestFile]:
        raise GitHubApiError("HTTP 401")

    async def pull_request_commits(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestCommit]:
        raise GitHubApiError("HTTP 401")


class OneRecordSource:
    def __init__(self, value: bytes) -> None:
        self._value = value

    async def next_batch(self) -> Sequence[Record]:
        return [Record("raw.github", 0, 0, self._value)]

    async def commit(self) -> None:
        return None


def test_normalize_reports_a_github_failure() -> None:
    body = (
        '{"action": "opened", "repository": {"id": 1, "full_name": "a/b"},'
        ' "installation": {"id": 1}, "pull_request": {"number": 1, "user": null, "body": null,'
        ' "head": {"ref": "x", "sha": "abc"}, "labels": [], "created_at": "2026-01-01T00:00:00Z",'
        ' "updated_at": "2026-01-01T00:00:00Z", "closed_at": null, "merged_at": null,'
        ' "merge_commit_sha": null}}'
    )
    raw = RawWebhook(delivery_id="d", event="pull_request", repo_id=1, body=body)

    @asynccontextmanager
    async def open_source(settings: KafkaSettings) -> AsyncIterator[OneRecordSource]:
        yield OneRecordSource(raw.model_dump_json().encode())

    @asynccontextmanager
    async def open_api(settings: GitHubSettings) -> AsyncIterator[FailingGitHubApi]:
        yield FailingGitHubApi()

    @asynccontextmanager
    async def open_publisher(settings: KafkaSettings) -> AsyncIterator[FakePublisher]:
        yield FakePublisher()

    command = NormalizeCommand(KafkaSettings(), GITHUB, open_source, open_publisher, open_api)
    failure = re.escape("GitHub API at https://api.github.com: HTTP 401")
    with pytest.raises(CommandError, match=failure):
        asyncio.run(command.run(NO_ARGUMENTS))


class EmptyHistoryApi(FailingGitHubApi):
    def __init__(self, failure: GitHubApiError | None = None) -> None:
        self._failure = failure
        self.since: list[datetime | None] = []

    async def repository(self, installation_id: int, repo: str) -> Repository:
        if self._failure is not None:
            raise self._failure
        return Repository(id=1, full_name=repo)

    async def pull_requests(
        self, installation_id: int, repo: str, since: datetime | None
    ) -> Sequence[PullRequestData]:
        self.since.append(since)
        return []

    async def pull_request_reviews(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[ReviewData]:
        return []

    async def check_runs(self, installation_id: int, repo: str, sha: str) -> Sequence[CheckRunData]:
        return []


def backfill_cli(api: EmptyHistoryApi, github: GitHubSettings = GITHUB) -> Cli:
    @asynccontextmanager
    async def open_api(settings: GitHubSettings) -> AsyncIterator[EmptyHistoryApi]:
        yield api

    @asynccontextmanager
    async def open_publisher(settings: KafkaSettings) -> AsyncIterator[FakePublisher]:
        yield FakePublisher()

    command = BackfillCommand(KafkaSettings(), github, open_publisher, open_api)
    return Cli(FakeVersionProvider(), Settings(), {"backfill": command})


@pytest.mark.parametrize(
    ("since", "expected"),
    [
        ("2026-11-01", datetime(2026, 11, 1, tzinfo=UTC)),
        ("2026-11-01T10:30:00", datetime(2026, 11, 1, 10, 30, tzinfo=UTC)),
        ("2026-11-01T10:30:00+02:00", datetime(2026, 11, 1, 8, 30, tzinfo=UTC)),
    ],
)
def test_backfill_reads_since_as_utc_unless_a_zone_is_given(
    since: str, expected: datetime, capsys: pytest.CaptureFixture[str]
) -> None:
    api = EmptyHistoryApi()
    argv = ["backfill", "--installation", "1", "--repo", "a/b", "--since", since]
    assert backfill_cli(api).run(argv) == 0
    assert api.since == [expected]
    assert capsys.readouterr().out.strip() == "backfill of a/b done"


def test_backfill_without_since_reads_every_pull_request() -> None:
    api = EmptyHistoryApi()
    assert backfill_cli(api).run(["backfill", "--installation", "1", "--repo", "a/b"]) == 0
    assert api.since == [None]


@pytest.mark.parametrize(
    "argv",
    [
        ["backfill", "--repo", "a/b"],
        ["backfill", "--installation", "1"],
        ["backfill", "--installation", "1", "--repo", "a/b", "--since", "yesterday"],
    ],
)
def test_backfill_rejects_incomplete_arguments(argv: list[str]) -> None:
    api = EmptyHistoryApi()
    assert backfill_cli(api).run(argv) != 0
    assert api.since == []


def test_backfill_requires_app_credentials(capsys: pytest.CaptureFixture[str]) -> None:
    cli = backfill_cli(EmptyHistoryApi(), GitHubSettings())
    assert cli.run(["backfill", "--installation", "1", "--repo", "a/b"]) == 1
    assert "TANDEMETRY_GITHUB__CLIENT_ID" in capsys.readouterr().err


def test_backfill_reports_a_github_failure(capsys: pytest.CaptureFixture[str]) -> None:
    cli = backfill_cli(EmptyHistoryApi(GitHubApiError("HTTP 401")))
    assert cli.run(["backfill", "--installation", "1", "--repo", "a/b"]) == 1
    assert capsys.readouterr().err.strip() == (
        "tandemetry backfill: GitHub API at https://api.github.com: HTTP 401"
    )
