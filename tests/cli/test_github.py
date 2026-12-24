import asyncio
import logging
import re
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
from opentelemetry.trace import Tracer
from pydantic import SecretStr

from tandemetry.cli.base import Cli, CommandError, PublisherFactory
from tandemetry.cli.github import BackfillCommand, NormalizeCommand
from tandemetry.events.ports import LagMetrics, PublishMetrics, Record
from tandemetry.ingest.github.ports import (
    GitHubApiError,
    GitHubMetrics,
    GitHubNotFoundError,
    GitHubUnavailableError,
)
from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.rest import GitHubApp, PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.webhooks import (
    CheckRunData,
    PullRequestData,
    Repository,
    ReviewData,
)
from tandemetry.settings import GitHubSettings, KafkaSettings
from tests.cli.support import NO_ARGUMENTS
from tests.fakes import FakeDeadLetters, FakeEventPublisher, FakeMetrics, open_no_op_tracer
from tests.ingest.github.support import APP_PEM

GITHUB = GitHubSettings(
    webhook_secret=SecretStr("hook-key"),
    client_id="Iv1.client",
    private_key=APP_PEM,
)
UNUSABLE_KEY = GITHUB.model_copy(update={"private_key": SecretStr("local")})
UNUSABLE_KEY_ERROR = (
    "TANDEMETRY_GITHUB__PRIVATE_KEY is not an unencrypted PEM RSA private key: "
    "not a PEM private key"
)


def test_normalize_requires_app_credentials() -> None:
    command = NormalizeCommand(KafkaSettings(), GitHubSettings(), FakeMetrics(), open_no_op_tracer)
    with pytest.raises(CommandError, match="TANDEMETRY_GITHUB__CLIENT_ID"):
        asyncio.run(command.run(NO_ARGUMENTS))


class FailingGitHubApi:
    async def app(self) -> GitHubApp:
        return GitHubApp(name="Tandemetry", slug="tandemetry")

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


class UnreadSource:
    async def next_batch(self) -> Sequence[Record]:
        raise AssertionError("read a record")

    async def commit(self) -> None:
        raise AssertionError("committed an offset")


class AppApi(FailingGitHubApi):
    def __init__(self, *failures: GitHubApiError) -> None:
        self._failures = list(failures)
        self.asked = 0

    async def app(self) -> GitHubApp:
        self.asked += 1
        if self._failures:
            raise self._failures.pop(0)
        return await super().app()


class OpenedResources:
    def __init__(self, api: AppApi | None = None) -> None:
        self._api = api or AppApi()
        self.opened: list[str] = []

    @asynccontextmanager
    async def source(
        self, settings: KafkaSettings, metrics: LagMetrics
    ) -> AsyncIterator[UnreadSource]:
        self.opened.append("source")
        yield UnreadSource()

    @asynccontextmanager
    async def publisher(
        self, settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeEventPublisher]:
        self.opened.append("publisher")
        yield FakeEventPublisher()

    @asynccontextmanager
    async def api(
        self, settings: GitHubSettings, metrics: GitHubMetrics
    ) -> AsyncIterator[FailingGitHubApi]:
        self.opened.append("api")
        yield self._api

    @asynccontextmanager
    async def dead_letters(
        self, settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeDeadLetters]:
        self.opened.append("dead letters")
        yield FakeDeadLetters()


def test_normalize_refuses_an_unusable_app_key_before_reading_a_record() -> None:
    resources = OpenedResources()
    command = NormalizeCommand(
        KafkaSettings(),
        UNUSABLE_KEY,
        FakeMetrics(),
        open_no_op_tracer,
        resources.source,
        resources.publisher,
        resources.api,
    )
    with pytest.raises(CommandError, match=re.escape(UNUSABLE_KEY_ERROR)) as raised:
        asyncio.run(command.run(NO_ARGUMENTS))
    assert raised.value.__suppress_context__
    assert resources.opened == []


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
    async def open_source(
        settings: KafkaSettings, metrics: LagMetrics
    ) -> AsyncIterator[OneRecordSource]:
        yield OneRecordSource(raw.model_dump_json().encode())

    @asynccontextmanager
    async def open_api(
        settings: GitHubSettings, metrics: GitHubMetrics
    ) -> AsyncIterator[FailingGitHubApi]:
        yield FailingGitHubApi()

    @asynccontextmanager
    async def open_publisher(
        settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeEventPublisher]:
        yield FakeEventPublisher()

    @asynccontextmanager
    async def open_dead_letters(
        settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeDeadLetters]:
        yield FakeDeadLetters()

    command = NormalizeCommand(
        KafkaSettings(),
        GITHUB,
        FakeMetrics(),
        open_no_op_tracer,
        open_source,
        open_publisher,
        open_api,
        open_dead_letters,
    )
    failure = re.escape("GitHub API at https://api.github.com: HTTP 401")
    with pytest.raises(CommandError, match=failure):
        asyncio.run(command.run(NO_ARGUMENTS))


KAFKA_OPENED = ["api", "publisher", "dead letters", "source"]
FAST_RETRY = GITHUB.model_copy(update={"retry_initial_s": 0.001})


def normalize_with(resources: OpenedResources, github: GitHubSettings = GITHUB) -> NormalizeCommand:
    return NormalizeCommand(
        KafkaSettings(),
        github,
        FakeMetrics(),
        open_no_op_tracer,
        resources.source,
        resources.publisher,
        resources.api,
        resources.dead_letters,
    )


@pytest.mark.parametrize(
    "refusal", [GitHubApiError("GET /app: HTTP 401"), GitHubNotFoundError("GET /app: HTTP 404")]
)
def test_normalize_refuses_an_app_github_does_not_confirm_before_opening_kafka(
    refusal: GitHubApiError,
) -> None:
    resources = OpenedResources(AppApi(refusal))
    with pytest.raises(CommandError) as raised:
        asyncio.run(normalize_with(resources).run(NO_ARGUMENTS))
    message = str(raised.value)
    assert f"did not confirm the App ({refusal})" in message
    assert "TANDEMETRY_GITHUB__CLIENT_ID" in message
    assert "TANDEMETRY_GITHUB__PRIVATE_KEY" in message
    assert GITHUB.client_id not in message
    assert resources.opened == ["api"]


def test_normalize_waits_for_github_then_names_the_app(caplog: pytest.LogCaptureFixture) -> None:
    api = AppApi(GitHubUnavailableError("HTTP 503"), GitHubUnavailableError("HTTP 503"))
    resources = OpenedResources(api)
    with caplog.at_level(logging.INFO), pytest.raises(AssertionError, match="read a record"):
        asyncio.run(normalize_with(resources, FAST_RETRY).run(NO_ARGUMENTS))
    assert api.asked == 3
    assert "GitHub App tandemetry confirmed" in caplog.text
    assert resources.opened == KAFKA_OPENED


def test_normalize_gives_up_on_an_unavailable_github_without_opening_kafka() -> None:
    impatient = GITHUB.model_copy(update={"batch_deadline_s": 0.001})
    resources = OpenedResources(AppApi(GitHubUnavailableError("HTTP 503")))
    with pytest.raises(CommandError, match="requests not done within"):
        asyncio.run(normalize_with(resources, impatient).run(NO_ARGUMENTS))
    assert resources.opened == ["api"]


def test_an_unverified_app_starts_with_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    api = AppApi()
    unverified = GITHUB.model_copy(update={"verify_app": False})
    with pytest.raises(AssertionError, match="read a record"):
        asyncio.run(normalize_with(OpenedResources(api), unverified).run(NO_ARGUMENTS))
    assert api.asked == 0
    assert "GitHub App not verified" in caplog.text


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


def backfill_cli(
    api: EmptyHistoryApi,
    github: GitHubSettings = GITHUB,
    publisher: PublisherFactory | None = None,
) -> Cli:
    @asynccontextmanager
    async def open_api(
        settings: GitHubSettings, metrics: GitHubMetrics
    ) -> AsyncIterator[EmptyHistoryApi]:
        yield api

    @asynccontextmanager
    async def open_publisher(
        settings: KafkaSettings, metrics: PublishMetrics, tracer: Tracer
    ) -> AsyncIterator[FakeEventPublisher]:
        yield FakeEventPublisher()

    command = BackfillCommand(
        KafkaSettings(), github, FakeMetrics(), publisher or open_publisher, open_api
    )
    return Cli("9.9.9", {"backfill": command})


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


def test_backfill_refuses_an_unusable_app_key(capsys: pytest.CaptureFixture[str]) -> None:
    api = EmptyHistoryApi()
    cli = backfill_cli(api, UNUSABLE_KEY)
    assert cli.run(["backfill", "--installation", "1", "--repo", "a/b"]) == 1
    assert capsys.readouterr().err.strip() == f"tandemetry backfill: {UNUSABLE_KEY_ERROR}"
    assert api.since == []


class UnknownAppHistoryApi(EmptyHistoryApi):
    async def app(self) -> GitHubApp:
        raise GitHubNotFoundError("GET /app: HTTP 404")


def test_backfill_refuses_an_app_github_does_not_confirm(
    capsys: pytest.CaptureFixture[str],
) -> None:
    api, resources = UnknownAppHistoryApi(), OpenedResources()
    cli = backfill_cli(api, publisher=resources.publisher)
    assert cli.run(["backfill", "--installation", "1", "--repo", "a/b"]) == 1
    assert "did not confirm the App (GET /app: HTTP 404)" in capsys.readouterr().err
    assert (api.since, resources.opened) == ([], [])
