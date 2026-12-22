from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta

from tandemetry.metrics.report import AgentWeek, CohortWeek, MetricsReader, WeekRange, week_of

WEEK = timedelta(weeks=1)
OUTCOME_DELAY = timedelta(weeks=2)


@dataclass(frozen=True)
class WeeklyReport:
    """The last complete week, and the outcomes of the newest week old enough to have them."""

    activity_week: date
    outcome_week: date
    activity: Sequence[CohortWeek]
    outcomes: Sequence[CohortWeek]
    agents: Sequence[AgentWeek]


async def read_weekly_report(reader: MetricsReader, today: date) -> WeeklyReport:
    """The report of the last week that ended before `today`, over all repositories."""
    activity_week = week_of(today) - WEEK
    outcome_week = activity_week - OUTCOME_DELAY
    cohorts = await reader.cohort_weeks(WeekRange(start=outcome_week, end=activity_week), None)
    agents = await reader.agent_weeks(WeekRange(start=activity_week, end=activity_week), None)
    return WeeklyReport(
        activity_week=activity_week,
        outcome_week=outcome_week,
        activity=[row for row in cohorts if row.week == activity_week],
        outcomes=[row for row in cohorts if row.week == outcome_week],
        agents=sorted(agents, key=lambda row: (-row.pull_requests, row.agent)),
    )
