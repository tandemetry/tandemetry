from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from tandemetry.attribution.engine import Attribution
from tandemetry.events.payloads import Commit, PullRequest


@dataclass(frozen=True)
class PullRequestKey:
    repo_id: int
    number: int


@dataclass(frozen=True)
class PullRequestHistory:
    """The latest snapshot of a pull request and every commit linked to it."""

    repo_id: int
    repo: str
    pull_request: PullRequest
    commits: tuple[Commit, ...]


@dataclass(frozen=True)
class AttributedPullRequest:
    repo_id: int
    repo: str
    number: int
    attribution: Attribution
    attributed_at: datetime


class PullRequestHistories(Protocol):
    async def load(self, keys: Collection[PullRequestKey]) -> Sequence[PullRequestHistory]:
        """Histories of the given pull requests; a pull request with no snapshot is absent."""


class AttributionStore(Protocol):
    async def write(self, results: Sequence[AttributedPullRequest]) -> None:
        """Persist attributions; the latest `attributed_at` of a pull request wins."""
