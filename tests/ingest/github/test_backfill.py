import asyncio
import copy
from datetime import UTC, datetime

import pytest

from tandemetry.events.envelope import Event
from tandemetry.events.payloads import PullRequest
from tandemetry.ingest.github.backfill import Backfill, BackfilledPullRequest, BackfillTarget
from tandemetry.ingest.github.normalizer import WebhookNormalizer
from tandemetry.ingest.github.rest import PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.retry import GitHubRetry
from tandemetry.ingest.github.webhooks import (
    CheckRunData,
    PullRequestData,
    ReviewData,
)
from tests.fakes import FakeEventPublisher, FakeMetrics, Sleeps
from tests.ingest.github.fakes import FakeHistoryApi
from tests.ingest.github.support import NOW, RETRY, Payload, RawFactory

TARGET = BackfillTarget(installation_id=1, repo="octocat/Hello-World", since=None)


def run_backfill(
    api: FakeHistoryApi, target: BackfillTarget = TARGET, sleeps: Sleeps | None = None
) -> tuple[list[BackfilledPullRequest], list[Event]]:
    publisher = FakeEventPublisher()
    backfill = Backfill(
        api, publisher, GitHubRetry(RETRY, FakeMetrics(), sleeps or Sleeps(), lambda: NOW)
    )

    async def collect() -> list[BackfilledPullRequest]:
        return [done async for done in backfill.run(target)]

    return asyncio.run(collect()), publisher.published


def pull(
    payload: Payload, number: int = 1347, updated_at: str = "2026-11-01T00:00:00Z"
) -> PullRequestData:
    data = copy.deepcopy(payload["pull_request"])
    data.update(number=number, updated_at=updated_at)
    return PullRequestData.model_validate(data)


def review(payload: Payload, **changes: object) -> ReviewData:
    return ReviewData.model_validate({**payload["review"], **changes})


def check_run(payload: Payload, **changes: object) -> CheckRunData:
    return CheckRunData.model_validate({**payload["check_run"], **changes})


def test_merged_pull_request_has_the_event_ids_of_its_webhooks(
    pull_request_payload: Payload,
    merged_payload: Payload,
    review_payload: Payload,
    check_run_payload: Payload,
    commits: list[PullRequestCommit],
    files: list[PullRequestFile],
    make_raw: RawFactory,
) -> None:
    merged = PullRequestData.model_validate(merged_payload["pull_request"])
    api = FakeHistoryApi(
        [merged],
        commits,
        files,
        [review(review_payload)],
        [check_run(check_run_payload)],
    )
    _, backfilled = run_backfill(api)

    normalizer = WebhookNormalizer(api)
    webhooks = [
        make_raw("pull_request", pull_request_payload),
        make_raw("pull_request", merged_payload),
        make_raw("pull_request_review", review_payload),
        make_raw("check_run", check_run_payload),
    ]

    async def normalize() -> list[Event]:
        return [event for raw in webhooks for event in await normalizer.normalize(raw)]

    from_webhooks = asyncio.run(normalize())
    assert sorted(event.event_id for event in backfilled) == sorted(
        event.event_id for event in from_webhooks
    )
    assert {event.payload.type for event in backfilled} == {
        "pull_request",
        "commit",
        "merge",
        "review",
        "check_run",
    }
    assert api.check_run_shas == [commit.sha for commit in commits]


def test_check_runs_of_every_commit_are_read_so_earlier_failures_count(
    pull_request_payload: Payload, check_run_payload: Payload, commits: list[PullRequestCommit]
) -> None:
    opened = pull(pull_request_payload)
    earlier = commits[-1].sha
    api = FakeHistoryApi(
        [opened],
        commits,
        runs=[
            check_run(check_run_payload, id=1, head_sha=earlier, conclusion="failure"),
            check_run(check_run_payload, id=2, head_sha=opened.head.sha, conclusion="success"),
        ],
    )
    _, published = run_backfill(api)
    runs = [event.payload for event in published if event.payload.type == "check_run"]
    assert {(run.head_sha, run.conclusion) for run in runs} == {
        (earlier, "failure"),
        (opened.head.sha, "success"),
    }
    assert sorted(api.check_run_shas) == sorted({commit.sha for commit in commits})


def test_the_head_commit_is_read_even_when_the_commit_list_misses_it(
    pull_request_payload: Payload,
) -> None:
    opened = pull(pull_request_payload)
    api = FakeHistoryApi([opened])
    run_backfill(api)
    assert api.check_run_shas == [opened.head.sha]


def test_open_pull_request_is_opened_with_its_commits_and_no_merge(
    pull_request_payload: Payload, commits: list[PullRequestCommit]
) -> None:
    api = FakeHistoryApi([pull(pull_request_payload)], commits)
    _, published = run_backfill(api)
    assert [event.payload.type for event in published] == ["pull_request"] + ["commit"] * len(
        commits
    )
    assert api.file_reads == []


def test_pending_reviews_ghost_reviewers_and_unfinished_check_runs_are_skipped(
    pull_request_payload: Payload, review_payload: Payload, check_run_payload: Payload
) -> None:
    api = FakeHistoryApi(
        [pull(pull_request_payload)],
        reviews=[review(review_payload, submitted_at=None), review(review_payload, user=None)],
        runs=[check_run(check_run_payload, conclusion=None, completed_at=None)],
    )
    _, published = run_backfill(api)
    assert [event.payload.type for event in published] == ["pull_request"]


def test_pull_requests_are_published_least_recently_updated_first(
    pull_request_payload: Payload,
) -> None:
    api = FakeHistoryApi(
        [
            pull(pull_request_payload, 3, "2026-11-20T00:00:00Z"),
            pull(pull_request_payload, 1, "2026-11-01T00:00:00Z"),
            pull(pull_request_payload, 2, "2026-11-10T00:00:00Z"),
        ]
    )
    since = datetime(2026, 10, 1, tzinfo=UTC)
    done, _ = run_backfill(api, BackfillTarget(1, "octocat/Hello-World", since))
    assert [(item.number, item.updated_at.day, item.published) for item in done] == [
        (1, 1, 1),
        (2, 10, 1),
        (3, 20, 1),
    ]
    assert api.since == [since]


def test_a_pull_request_that_is_gone_is_skipped_and_the_rest_continue(
    pull_request_payload: Payload, caplog: pytest.LogCaptureFixture
) -> None:
    api = FakeHistoryApi(
        [
            pull(pull_request_payload, 1, "2026-11-01T00:00:00Z"),
            pull(pull_request_payload, 2, "2026-11-02T00:00:00Z"),
        ]
    )
    api.missing.add(1)
    done, published = run_backfill(api)
    assert [(item.number, item.published, item.skipped) for item in done] == [
        (1, 0, True),
        (2, 1, False),
    ]
    assert [
        event.payload.number for event in published if isinstance(event.payload, PullRequest)
    ] == [2]
    assert "skipped pull request #1" in caplog.text


def test_rate_limit_is_waited_out_and_the_read_retried(
    pull_request_payload: Payload, commits: list[PullRequestCommit]
) -> None:
    api = FakeHistoryApi([pull(pull_request_payload)], commits)
    api.rate_limits = 1
    sleeps = Sleeps()
    done, _ = run_backfill(api, sleeps=sleeps)
    assert sleeps.waits == [30.0]
    assert done[0].published == 1 + len(commits)
