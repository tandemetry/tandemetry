from collections.abc import Sequence

from tandemetry.metrics.report import AgentWeek, CohortWeek, WeekRange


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

    async def cohort_weeks(self, weeks: WeekRange) -> Sequence[CohortWeek]:
        self._read(weeks)
        return self._cohort_rows

    async def agent_weeks(self, weeks: WeekRange) -> Sequence[AgentWeek]:
        self._read(weeks)
        return self._agent_rows

    def _read(self, weeks: WeekRange) -> None:
        self.ranges.append(weeks)
        if self._error is not None:
            raise self._error
