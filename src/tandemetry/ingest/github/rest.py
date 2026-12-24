from pydantic import AwareDatetime, NonNegativeInt, field_validator

from tandemetry.ingest.github.webhooks import Account, CheckRunData, GitHubModel


class PullRequestFile(GitHubModel):
    filename: str
    status: str
    additions: NonNegativeInt
    deletions: NonNegativeInt
    patch: str | None = None


class GitAuthor(GitHubModel):
    email: str


class GitCommitter(GitHubModel):
    date: AwareDatetime


class GitCommit(GitHubModel):
    author: GitAuthor
    committer: GitCommitter
    message: str


class PullRequestCommit(GitHubModel):
    sha: str
    author: Account | None
    commit: GitCommit

    @field_validator("author", mode="before")
    @classmethod
    def _empty_object_is_no_account(cls, author: object) -> object:
        return None if author == {} else author


class InstallationToken(GitHubModel):
    token: str
    expires_at: AwareDatetime


class GitHubApp(GitHubModel):
    name: str
    slug: str | None = None


class CheckRunsPage(GitHubModel):
    check_runs: tuple[CheckRunData, ...]
