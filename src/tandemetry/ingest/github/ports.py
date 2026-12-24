from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

from tandemetry.ingest.github.raw import RawWebhook
from tandemetry.ingest.github.rest import GitHubApp, PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.webhooks import CheckRunData, PullRequestData, Repository, ReviewData


class InvalidWebhookError(Exception):
    """A delivery that does not have the shape or data its event requires."""


class GitHubApiError(Exception):
    """A GitHub API request that failed and should not be retried as is."""


class GitHubUnavailableError(GitHubApiError):
    """A transient failure: server error, timeout or broken connection."""


class GitHubRateLimitedError(GitHubApiError):
    """The rate limit is exhausted until `retry_at`."""

    def __init__(self, retry_at: datetime) -> None:
        super().__init__(f"rate limited until {retry_at.isoformat()}")
        self.retry_at = retry_at


class GitHubNotFoundError(GitHubApiError):
    """The resource or installation no longer exists or is no longer accessible."""


class GitHubUnprocessableError(GitHubApiError):
    """GitHub understood the request but cannot produce the answer."""


class GitHubMetrics(Protocol):
    def github_request_done(self, status: int | None) -> None:
        """Record one API request by response status, `None` when no response arrived."""

    def github_rate_limit_waited(self, seconds: float) -> None:
        """Record one wait for a rate limit reset."""


class GitHubApi(Protocol):
    async def pull_request_files(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestFile]:
        """Every file changed by a pull request; empty when GitHub cannot compute its diff."""

    async def pull_request_commits(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestCommit]:
        """Every commit of a pull request."""


class GitHubAppApi(Protocol):
    async def app(self) -> GitHubApp:
        """The App the configured credentials belong to."""


class GitHubHistoryApi(GitHubApi, Protocol):
    async def repository(self, installation_id: int, repo: str) -> Repository:
        """The repository named `owner/name`."""

    async def pull_requests(
        self, installation_id: int, repo: str, since: datetime | None
    ) -> Sequence[PullRequestData]:
        """Pull requests in any state updated at or after `since`, most recently updated first."""

    async def pull_request_reviews(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[ReviewData]:
        """Every review of a pull request."""

    async def check_runs(self, installation_id: int, repo: str, sha: str) -> Sequence[CheckRunData]:
        """Every check run of a commit, including reruns."""


class RawWebhookPublisher(Protocol):
    async def publish(self, webhook: RawWebhook) -> None:
        """Hand a delivery to the raw stream; publishing it again is allowed."""


class DeliveryLedgerUnavailableError(Exception):
    """The ledger of received deliveries could not be read or written."""


class DeliveryLedger(Protocol):
    async def claim(self, digest: bytes, at: datetime, seen_after: datetime) -> bool:
        """Record `digest` as received at `at`; `False` if already received after `seen_after`."""

    async def release(self, digest: bytes) -> None:
        """Forget `digest`, so its next delivery counts as the first."""

    async def purge(self, before: datetime) -> None:
        """Forget every delivery received at or before `before`."""
