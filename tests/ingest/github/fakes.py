from collections.abc import Sequence
from datetime import datetime, timedelta

from tandemetry.ingest.github.ports import GitHubNotFoundError, GitHubRateLimitedError
from tandemetry.ingest.github.rest import GitHubApp, PullRequestCommit, PullRequestFile
from tandemetry.ingest.github.webhooks import CheckRunData, PullRequestData, Repository, ReviewData
from tests.ingest.github.support import NOW

REPOSITORY = Repository(id=1296269, full_name="octocat/Hello-World")


class FakeHistoryApi:
    def __init__(
        self,
        pulls: Sequence[PullRequestData],
        commits: Sequence[PullRequestCommit] = (),
        files: Sequence[PullRequestFile] = (),
        reviews: Sequence[ReviewData] = (),
        runs: Sequence[CheckRunData] = (),
    ) -> None:
        self._pulls = pulls
        self._commits = commits
        self._files = files
        self._reviews = reviews
        self._runs = runs
        self.missing: set[int] = set()
        self.rate_limits = 0
        self.since: list[datetime | None] = []
        self.check_run_shas: list[str] = []
        self.file_reads: list[int] = []

    async def app(self) -> GitHubApp:
        return GitHubApp(name="Tandemetry", slug="tandemetry")

    async def repository(self, installation_id: int, repo: str) -> Repository:
        return REPOSITORY

    async def pull_requests(
        self, installation_id: int, repo: str, since: datetime | None
    ) -> Sequence[PullRequestData]:
        self.since.append(since)
        return self._pulls

    async def pull_request_commits(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestCommit]:
        if number in self.missing:
            raise GitHubNotFoundError(f"pull request {number}")
        if self.rate_limits:
            self.rate_limits -= 1
            raise GitHubRateLimitedError(NOW + timedelta(seconds=30))
        return self._commits

    async def pull_request_files(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[PullRequestFile]:
        self.file_reads.append(number)
        return self._files

    async def pull_request_reviews(
        self, installation_id: int, repo: str, number: int
    ) -> Sequence[ReviewData]:
        return self._reviews

    async def check_runs(self, installation_id: int, repo: str, sha: str) -> Sequence[CheckRunData]:
        self.check_run_shas.append(sha)
        return [run for run in self._runs if run.head_sha == sha]
