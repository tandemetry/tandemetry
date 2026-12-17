from collections.abc import Sequence

from tandemetry.api.rate_limit import RateLimits
from tandemetry.metrics.report import AgentWeek, CohortWeek, WeekRange
from tests.fakes import FakeMetrics

NO_LIMITS = RateLimits(FakeMetrics(), None, None)


class FakeMetricsReader:
    def __init__(
        self,
        cohort_rows: Sequence[CohortWeek] = (),
        agent_rows: Sequence[AgentWeek] = (),
        error: Exception | None = None,
    ) -> None:
        self._cohort_rows = cohort_rows
        self._agent_rows = agent_rows
        self._error = error
        self.ranges: list[WeekRange] = []
        self.repos: list[str | None] = []

    async def cohort_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[CohortWeek]:
        self._read(weeks, repo)
        return self._cohort_rows

    async def agent_weeks(self, weeks: WeekRange, repo: str | None) -> Sequence[AgentWeek]:
        self._read(weeks, repo)
        return self._agent_rows

    def _read(self, weeks: WeekRange, repo: str | None) -> None:
        self.ranges.append(weeks)
        self.repos.append(repo)
        if self._error is not None:
            raise self._error
