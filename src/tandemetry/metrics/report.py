from collections.abc import Sequence
from datetime import date, timedelta
from typing import Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from tandemetry.attribution.engine import AttributionLabel


def week_of(day: date) -> date:
    """The Monday that starts the week of `day`."""
    return day - timedelta(days=day.weekday())


class WeekRange(BaseModel):
    """An inclusive range of weeks, each named by its Monday."""

    model_config = ConfigDict(frozen=True, validate_by_name=True)

    start: date = Field(alias="from")
    end: date = Field(alias="to")

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.start > self.end:
            raise ValueError("from is after to")
        return self

    @classmethod
    def of(cls, start: date | None, end: date | None, today: date, default_weeks: int) -> Self:
        """The weeks from `start` to `end`, the last `default_weeks` up to `today` by default."""
        last = week_of(end or today)
        first = week_of(start) if start else last - timedelta(weeks=default_weeks - 1)
        return cls(start=first, end=last)


class CohortWeek(BaseModel):
    """Metrics and 14-day outcomes of the pull requests one cohort opened in one week."""

    week: date
    cohort: AttributionLabel
    pull_requests: int
    pr_share: float
    closed: int
    merged: int
    merge_rate: float | None
    ci_failed: int
    ci_failure_rate: float
    median_hours_to_first_review: float | None
    median_hours_to_merge: float | None
    settled: int
    reverted: int
    revert_rate: float | None
    reworked: int
    rework_rate: float | None


class CohortReport(WeekRange):
    """Cohort weeks within a range; weeks without pull requests are left out."""

    weeks: Sequence[CohortWeek]


class AgentWeek(BaseModel):
    """Metrics, autonomy and 14-day outcomes of the pull requests one agent took part in."""

    week: date
    agent: str
    pull_requests: int
    pr_share: float
    mixed: int
    closed: int
    merged: int
    merge_rate: float | None
    merged_autonomously: int
    autonomy: float | None
    ci_failed: int
    ci_failure_rate: float
    median_hours_to_first_review: float | None
    median_hours_to_merge: float | None
    settled: int
    reverted: int
    revert_rate: float | None
    reworked: int
    rework_rate: float | None


class AgentReport(WeekRange):
    """Agent weeks within a range; weeks without the agent's pull requests are left out."""

    weeks: Sequence[AgentWeek]


class MetricsUnavailableError(Exception):
    """The metric store could not be read."""


class MetricsReader(Protocol):
    async def cohort_weeks(self, weeks: WeekRange) -> Sequence[CohortWeek]: ...

    async def agent_weeks(self, weeks: WeekRange) -> Sequence[AgentWeek]: ...
