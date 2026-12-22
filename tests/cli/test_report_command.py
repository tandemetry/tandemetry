import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

import pytest
from pydantic import HttpUrl, Secret

from tandemetry.attribution.engine import AttributionLabel
from tandemetry.cli.base import Cli
from tandemetry.cli.report import ReportCommand
from tandemetry.metrics.report import MetricsReader, MetricsUnavailableError
from tandemetry.reports.slack import (
    DeliveryUnconfirmedError,
    MessageRefusedError,
    MessageSender,
    SlackMessage,
)
from tandemetry.settings import ReportSettings
from tests.api.fakes import NOW, FakeMetricsReader
from tests.reports.builders import cohort_week

WEBHOOK = "https://hooks.slack.test/services/T0/B0/hidden"
SETTINGS = ReportSettings.model_validate({"api_key": "tdm_key", "slack": {"webhook_url": WEBHOOK}})
WITHOUT_WEBHOOK = ReportSettings.model_validate({"api_key": "tdm_key"})
TITLE = "Agents vs humans: Nov 30 - Dec 6, 2026"


class FakeSender:
    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.sent: list[SlackMessage] = []

    async def send(self, message: SlackMessage) -> None:
        self.sent.append(message)
        if self._error is not None:
            raise self._error


def run(
    argv: Sequence[str],
    sender: FakeSender,
    settings: ReportSettings = SETTINGS,
    reader: FakeMetricsReader | None = None,
) -> int:
    @asynccontextmanager
    async def open_reader(settings: ReportSettings) -> AsyncIterator[MetricsReader]:
        yield reader or FakeMetricsReader()

    @asynccontextmanager
    async def open_sender(url: Secret[HttpUrl], timeout_s: float) -> AsyncIterator[MessageSender]:
        assert (str(url.get_secret_value()), timeout_s) == (WEBHOOK, 10.0)
        yield sender

    command = ReportCommand(settings, open_reader, open_sender, lambda: NOW)
    return Cli("0", {"report": command}).run(["report", *argv])


def test_the_report_is_posted_once(capsys: pytest.CaptureFixture[str]) -> None:
    sender = FakeSender()
    assert run(["slack"], sender) == 0
    (message,) = sender.sent
    assert message.text == f"{TITLE}. PRs opened: 0."
    assert capsys.readouterr().out.strip() == f"posted: {message.text}"


def test_a_dry_run_prints_the_payload_and_needs_no_webhook(
    capsys: pytest.CaptureFixture[str],
) -> None:
    sender = FakeSender()
    rows = [cohort_week(NOW.date().replace(month=11, day=30), AttributionLabel.AGENT)]
    assert run(["slack", "--dry-run"], sender, WITHOUT_WEBHOOK, FakeMetricsReader(rows)) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["text"] == f"{TITLE}. PRs opened: 10."
    assert payload["blocks"][0]["type"] == "header"
    assert not sender.sent


@pytest.mark.parametrize(
    ("settings", "variable"),
    [
        (ReportSettings(), "TANDEMETRY_REPORT__API_KEY"),
        (WITHOUT_WEBHOOK, "TANDEMETRY_REPORT__SLACK__WEBHOOK_URL"),
    ],
)
def test_a_missing_secret_is_named_before_anything_is_read(
    settings: ReportSettings, variable: str, capsys: pytest.CaptureFixture[str]
) -> None:
    sender, reader = FakeSender(), FakeMetricsReader()
    assert run(["slack"], sender, settings, reader) == 1
    assert f"set {variable}" in capsys.readouterr().err
    assert not sender.sent and not reader.ranges


def test_unavailable_metrics_post_nothing(capsys: pytest.CaptureFixture[str]) -> None:
    sender = FakeSender()
    reader = FakeMetricsReader(error=MetricsUnavailableError("HTTP 503"))
    assert run(["slack"], sender, reader=reader) == 1
    assert capsys.readouterr().err.strip() == (
        "tandemetry report: Metrics API at http://127.0.0.1:8000/: HTTP 503"
    )
    assert not sender.sent


@pytest.mark.parametrize(
    ("error", "exit_code", "message"),
    [
        (MessageRefusedError("HTTP 404 no_service"), 1, "nothing was posted"),
        (DeliveryUnconfirmedError("ReadTimeout"), 3, "may have been posted"),
    ],
)
def test_the_exit_code_tells_whether_a_retry_is_safe(
    error: Exception, exit_code: int, message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    sender = FakeSender(error)
    assert run(["slack"], sender) == exit_code
    output = capsys.readouterr().err
    assert str(error) in output and message in output
    assert len(sender.sent) == 1


def test_a_channel_is_required() -> None:
    assert run([], FakeSender()) == 2
