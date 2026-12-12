from abc import ABC, abstractmethod
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, NonNegativeInt, PositiveInt, model_validator

from tandemetry.events.model import DomainModel

Sha = Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
Login = Annotated[str, Field(min_length=1)]


class Payload(DomainModel, ABC):
    type: str

    @property
    @abstractmethod
    def natural_key(self) -> str:
        """Identity of the fact within its type and repository."""


class PullRequestAction(StrEnum):
    OPENED = "opened"
    EDITED = "edited"
    CLOSED = "closed"
    REOPENED = "reopened"


class CheckConclusion(StrEnum):
    SUCCESS = "success"
    FAILURE = "failure"
    NEUTRAL = "neutral"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"
    TIMED_OUT = "timed_out"
    ACTION_REQUIRED = "action_required"
    STALE = "stale"


class LineRange(DomainModel):
    """Inclusive line numbers; `end == start - 1` is the gap before line `start`."""

    start: PositiveInt
    end: NonNegativeInt

    @model_validator(mode="after")
    def _ends_at_or_after_its_gap(self) -> Self:
        if self.end < self.start - 1:
            raise ValueError("a line range must end at or after start - 1")
        return self


LineRanges = tuple[LineRange, ...]


class FileChange(DomainModel):
    """A changed file; ranges are `None` when the diff is unknown."""

    path: str = Field(min_length=1)
    additions: NonNegativeInt
    deletions: NonNegativeInt
    old_ranges: LineRanges | None = None
    new_ranges: LineRanges | None = None

    @model_validator(mode="after")
    def _knows_both_sides_or_neither(self) -> Self:
        if (self.old_ranges is None) != (self.new_ranges is None):
            raise ValueError("old_ranges and new_ranges must both be known or both unknown")
        return self


class PullRequest(Payload):
    type: Literal["pull_request"] = "pull_request"
    number: PositiveInt
    action: PullRequestAction
    author: Login
    body: str
    head_branch: str
    labels: tuple[str, ...]

    @property
    def natural_key(self) -> str:
        return f"{self.number}:{self.action}"


class Commit(Payload):
    type: Literal["commit"] = "commit"
    sha: Sha
    pull_request: PositiveInt | None
    author_login: Login | None
    author_email: str
    message: str

    @property
    def natural_key(self) -> str:
        return f"{self.sha}:{self.pull_request or ''}"


class Review(Payload):
    type: Literal["review"] = "review"
    review_id: PositiveInt
    pull_request: PositiveInt
    reviewer: Login

    @property
    def natural_key(self) -> str:
        return str(self.review_id)


class CheckRun(Payload):
    type: Literal["check_run"] = "check_run"
    check_run_id: PositiveInt
    name: str
    head_sha: Sha
    conclusion: CheckConclusion

    @property
    def natural_key(self) -> str:
        return str(self.check_run_id)


class Merge(Payload):
    type: Literal["merge"] = "merge"
    pull_request: PositiveInt
    merge_commit_sha: Sha
    files: tuple[FileChange, ...]

    @property
    def natural_key(self) -> str:
        return str(self.pull_request)


class PushedCommit(DomainModel):
    sha: Sha
    message: str
    paths: tuple[str, ...]


class Push(Payload):
    type: Literal["push"] = "push"
    head_sha: Sha
    commits: tuple[PushedCommit, ...] = Field(min_length=1)

    @property
    def natural_key(self) -> str:
        return self.head_sha


class Revert(Payload):
    type: Literal["revert"] = "revert"
    sha: Sha
    reverted_shas: tuple[Sha, ...]
    reverted_pull_request: PositiveInt | None

    @property
    def natural_key(self) -> str:
        return self.sha

    @model_validator(mode="after")
    def _has_a_target(self) -> Self:
        if not self.reverted_shas and self.reverted_pull_request is None:
            raise ValueError("a revert must name reverted commits or a reverted pull request")
        return self
