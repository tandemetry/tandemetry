import argparse
import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Protocol

from opentelemetry.trace import NoOpTracer

from tandemetry.cli.base import (
    Command,
    CommandError,
    DeadLetterFactory,
    PublisherFactory,
    SourceFactory,
    reported_failures,
)
from tandemetry.events.kafka import kafka_event_publisher
from tandemetry.events.ports import ConsumerMetrics, PublishMetrics
from tandemetry.ingest.github.auth import InvalidAppKeyError, app_private_key
from tandemetry.ingest.github.backfill import Backfill, BackfillTarget
from tandemetry.ingest.github.client import github_api
from tandemetry.ingest.github.kafka import kafka_raw_dead_letters, kafka_raw_webhook_source
from tandemetry.ingest.github.normalizer import WebhookNormalizer
from tandemetry.ingest.github.ports import (
    GitHubApi,
    GitHubApiError,
    GitHubAppApi,
    GitHubHistoryApi,
    GitHubMetrics,
)
from tandemetry.ingest.github.retry import GitHubRetry, RetryPolicy
from tandemetry.ingest.github.worker import NormalizerWorker
from tandemetry.observability.tracing import TracerFactory
from tandemetry.settings import GitHubSettings, KafkaSettings

logger = logging.getLogger(__name__)


class NormalizeApi(GitHubApi, GitHubAppApi, Protocol): ...


class BackfillApi(GitHubHistoryApi, GitHubAppApi, Protocol): ...


ApiFactory = Callable[[GitHubSettings, GitHubMetrics], AbstractAsyncContextManager[NormalizeApi]]
HistoryApiFactory = Callable[
    [GitHubSettings, GitHubMetrics], AbstractAsyncContextManager[BackfillApi]
]


class BackfillMetrics(GitHubMetrics, PublishMetrics, Protocol): ...


class NormalizeMetrics(ConsumerMetrics, GitHubMetrics, PublishMetrics, Protocol): ...


def require_app_credentials(settings: GitHubSettings) -> None:
    """Fail unless usable GitHub App credentials are configured."""
    if not settings.client_id or not settings.private_key.get_secret_value():
        raise CommandError("set TANDEMETRY_GITHUB__CLIENT_ID and TANDEMETRY_GITHUB__PRIVATE_KEY")
    try:
        app_private_key(settings.private_key)
    except InvalidAppKeyError as error:
        raise CommandError(
            f"TANDEMETRY_GITHUB__PRIVATE_KEY is not an unencrypted PEM RSA private key: {error}"
        ) from None


def github_retry(settings: GitHubSettings, metrics: GitHubMetrics) -> GitHubRetry:
    """Retries of GitHub requests under the configured policy."""
    return GitHubRetry(
        RetryPolicy(
            initial_s=settings.retry_initial_s,
            max_s=settings.retry_max_s,
            rate_limit_max_wait_s=settings.rate_limit_max_wait_s,
            batch_deadline_s=settings.batch_deadline_s,
        ),
        metrics,
    )


async def confirm_app(api: GitHubAppApi, settings: GitHubSettings, retry: GitHubRetry) -> None:
    """Fail unless GitHub recognises the App, waiting while GitHub cannot answer."""
    if not settings.verify_app:
        logger.warning("GitHub App not verified: TANDEMETRY_GITHUB__VERIFY_APP is off")
        return
    try:
        app = await retry.call(api.app, retry.deadline())
    except GitHubApiError as error:
        raise CommandError(
            f"GitHub API at {settings.api_url} did not confirm the App ({error}): check that "
            "TANDEMETRY_GITHUB__CLIENT_ID and TANDEMETRY_GITHUB__PRIVATE_KEY belong to the same "
            "existing App and that the clock is right"
        ) from None
    logger.info("GitHub App %s confirmed", app.slug or app.name)


def since_date(value: str) -> datetime:
    """An ISO date or time from the command line; one without a zone is UTC."""
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an ISO date or time: {value!r}") from None
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


class NormalizeCommand(Command):
    help = "normalize raw GitHub webhooks into events until interrupted"

    def __init__(
        self,
        kafka: KafkaSettings,
        github: GitHubSettings,
        metrics: NormalizeMetrics,
        open_tracer: TracerFactory,
        open_source: SourceFactory = kafka_raw_webhook_source,
        open_publisher: PublisherFactory = kafka_event_publisher,
        open_api: ApiFactory = github_api,
        open_dead_letters: DeadLetterFactory = kafka_raw_dead_letters,
    ) -> None:
        self._kafka = kafka
        self._github = github
        self._metrics = metrics
        self._open_tracer = open_tracer
        self._open_source = open_source
        self._open_publisher = open_publisher
        self._open_api = open_api
        self._open_dead_letters = open_dead_letters

    async def run(self, arguments: argparse.Namespace) -> None:
        require_app_credentials(self._github)
        retry = github_retry(self._github, self._metrics)
        with reported_failures(kafka=self._kafka, github=self._github):
            async with (
                self._open_tracer() as tracer,
                self._open_api(self._github, self._metrics) as api,
            ):
                await confirm_app(api, self._github, retry)
                async with (
                    self._open_publisher(self._kafka, self._metrics, tracer) as publisher,
                    self._open_dead_letters(self._kafka, self._metrics, tracer) as dead_letters,
                    self._open_source(self._kafka, self._metrics) as source,
                ):
                    print(f"normalizing {self._kafka.raw_topic} as {self._kafka.normalizer_group}")
                    worker = NormalizerWorker(
                        source,
                        WebhookNormalizer(api),
                        publisher,
                        dead_letters,
                        retry,
                        self._metrics,
                        tracer,
                    )
                    await worker.run()


class BackfillCommand(Command):
    help = "publish the pull request history of a repository as events"

    def __init__(
        self,
        kafka: KafkaSettings,
        github: GitHubSettings,
        metrics: BackfillMetrics,
        open_publisher: PublisherFactory = kafka_event_publisher,
        open_api: HistoryApiFactory = github_api,
    ) -> None:
        self._kafka = kafka
        self._github = github
        self._metrics = metrics
        self._open_publisher = open_publisher
        self._open_api = open_api

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--installation", type=int, required=True, help="App installation id")
        parser.add_argument("--repo", required=True, help="repository as owner/name")
        parser.add_argument(
            "--since",
            type=since_date,
            help="only pull requests updated at or after this ISO date or time (UTC by default)",
        )

    async def run(self, arguments: argparse.Namespace) -> None:
        require_app_credentials(self._github)
        retry = github_retry(self._github, self._metrics)
        target = BackfillTarget(arguments.installation, arguments.repo, arguments.since)
        with reported_failures(kafka=self._kafka, github=self._github):
            async with self._open_api(self._github, self._metrics) as api:
                await confirm_app(api, self._github, retry)
                async with self._open_publisher(
                    self._kafka, self._metrics, NoOpTracer()
                ) as publisher:
                    async for done in Backfill(api, publisher, retry).run(target):
                        updated = done.updated_at.astimezone(UTC).isoformat()
                        outcome = (
                            f"skipped #{done.number}"
                            if done.skipped
                            else f"backfilled #{done.number} ({done.published} events)"
                        )
                        print(f"{outcome}; resume with --since {updated}")
        print(f"backfill of {target.repo} done")
