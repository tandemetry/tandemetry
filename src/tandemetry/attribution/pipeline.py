from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from tandemetry.attribution.engine import Attribution, AttributionEngine
from tandemetry.events.envelope import Event
from tandemetry.events.payloads import Commit, PullRequest
from tandemetry.events.ports import EventSink

Clock = Callable[[], datetime]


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


def touched_pull_request(event: Event) -> PullRequestKey | None:
    """The pull request whose attribution an event can change, if any."""
    match event.payload:
        case PullRequest(number=number) | Commit(pull_request=int(number)):
            return PullRequestKey(event.repo_id, number)
        case _:
            return None


class PullRequestAttributor:
    """Event sink that stores events, then re-attributes every pull request they touch."""

    def __init__(
        self,
        events: EventSink,
        histories: PullRequestHistories,
        engine: AttributionEngine,
        results: AttributionStore,
        clock: Clock,
    ) -> None:
        self._events = events
        self._histories = histories
        self._engine = engine
        self._results = results
        self._clock = clock

    async def write(self, events: Sequence[Event]) -> None:
        await self._events.write(events)
        keys = {key for event in events if (key := touched_pull_request(event)) is not None}
        if not keys:
            return
        histories = await self._histories.load(keys)
        attributed_at = self._clock()
        await self._results.write(
            [
                AttributedPullRequest(
                    history.repo_id,
                    history.repo,
                    history.pull_request.number,
                    self._engine.attribute(history.pull_request, history.commits),
                    attributed_at,
                )
                for history in histories
            ]
        )
