import argparse
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager

from pydantic import HttpUrl, Secret

from tandemetry.cli.base import Command, CommandError
from tandemetry.clock import Clock, utc_now
from tandemetry.metrics.report import MetricsReader, MetricsUnavailableError
from tandemetry.reports.metrics_api import http_metrics_reader
from tandemetry.reports.slack import (
    DeliveryUnconfirmedError,
    MessageRefusedError,
    MessageSender,
    SlackMessage,
    slack_message,
)
from tandemetry.reports.slack_webhook import slack_webhook
from tandemetry.reports.weekly import read_weekly_report
from tandemetry.settings import ReportSettings

UNCONFIRMED_EXIT_CODE = 3

ReaderFactory = Callable[[ReportSettings], AbstractAsyncContextManager[MetricsReader]]
SenderFactory = Callable[[Secret[HttpUrl], float], AbstractAsyncContextManager[MessageSender]]


class ReportCommand(Command):
    help = "send the weekly report of agents vs humans"

    def __init__(
        self,
        settings: ReportSettings,
        open_reader: ReaderFactory = http_metrics_reader,
        open_sender: SenderFactory = slack_webhook,
        clock: Clock = utc_now,
    ) -> None:
        self._settings = settings
        self._open_reader = open_reader
        self._open_sender = open_sender
        self._clock = clock

    def configure(self, parser: argparse.ArgumentParser) -> None:
        channels = parser.add_subparsers(dest="channel", required=True)
        slack = channels.add_parser("slack", help="post last week's report to a Slack webhook")
        slack.add_argument(
            "--dry-run", action="store_true", help="print the message instead of posting it"
        )

    async def run(self, arguments: argparse.Namespace) -> None:
        if not self._settings.api_key.get_secret_value():
            raise CommandError("set TANDEMETRY_REPORT__API_KEY")
        if arguments.dry_run:
            print((await self._message()).model_dump_json(indent=2))
            return
        webhook_url = self._settings.slack.webhook_url
        if webhook_url is None:
            raise CommandError("set TANDEMETRY_REPORT__SLACK__WEBHOOK_URL or use --dry-run")
        await self._post(await self._message(), webhook_url)

    async def _message(self) -> SlackMessage:
        try:
            async with self._open_reader(self._settings) as reader:
                return slack_message(await read_weekly_report(reader, self._clock().date()))
        except MetricsUnavailableError as error:
            raise CommandError(f"Metrics API at {self._settings.api_url}: {error}") from error

    async def _post(self, message: SlackMessage, webhook_url: Secret[HttpUrl]) -> None:
        try:
            async with self._open_sender(webhook_url, self._settings.slack.timeout_s) as sender:
                await sender.send(message)
        except MessageRefusedError as error:
            raise CommandError(f"Slack webhook: {error}; nothing was posted") from error
        except DeliveryUnconfirmedError as error:
            raise CommandError(
                f"Slack webhook: {error}; the report may have been posted, "
                "check the channel before running again",
                exit_code=UNCONFIRMED_EXIT_CODE,
            ) from error
        print(f"posted: {message.text}")
